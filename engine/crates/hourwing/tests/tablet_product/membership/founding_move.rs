// SPDX-License-Identifier: Apache-2.0
//! Local loopback multi-process regression for `HOURWING-PLAN.md` §2.1 (task 130):
//! moving each founding Raft voter's data directory (`{1, 2, 3}`) one node at a time to an
//! independent root under the test tempdir while preserving founding node IDs, fixed peer
//! addresses in `manifest.json`, and existing peer TLS identities.
//!
//! What this regression verifies on real product processes (`Node`), real CLI (`hourwing status`),
//! peer RPC `STATUS`, `/api/v1/export`, PromQL queries, and `/api/v1/metadata`:
//! 1. **Old process exit (anti-dual-active guard)**: before copying data or starting the replacement
//!    process, the old process exits cleanly (`SIGTERM` + `wait()` on Unix) and both its client and
//!    peer loopback ports refuse connections.
//! 2. **Persisted data copy completeness & original retention**: every persisted artifact under
//!    `disk/` (identity and enrollment, Raft checkpoint and WAL, `cluster_meta.json`, and
//!    `node-{id}/` storage pool files, excluding the ephemeral `tablet-process.lock`) is copied
//!    byte-for-byte into `moved-root/node-{id}/disk`, while the original `process-{id}/disk`
//!    directory stays untouched through the entire rotation and final cold restart.
//! 3. **Membership & configuration stability**: the other two founding voters keep Raft majority
//!    (accepting RouteKey registrations, RF=2 writes, and readbacks while one voter is down); no
//!    `remove` or `relocate-voter` mutation occurs (`members == [1, 2, 3]`, `learners == []`,
//!    `removed_nodes == []`, `applied_voter_configs == [[1, 2, 3]]`, unchanged
//!    `membership_log_id`), `manifest.json` fixed peer addresses stay unchanged, and peer TLS
//!    certificates/private keys are neither modified nor moved.
//! 4. **Real two-replica storage catch-up & readback**: each moved voter starts from its new data
//!    directory (`--tablet-bootstrap` off), catches up Raft state and missed writes by keeping its
//!    copied local history (`enrollments_kept >= pre_tablets.len()`, `enrollments_fresh == 0`),
//!    reaches verified dual-replica coverage with matching physical `(epoch, committed)` fences and
//!    `durable == committed` on every tablet before the next voter moves, and passes CLI `status`,
//!    `/api/v1/export`, PromQL `sum(...)`, `/api/v1/series/count`, `/api/v1/status/tsdb`, and
//!    `/api/v1/metadata` verification through a final full cold restart purely on the moved roots.
//!
//! **Explicit non-coverage vs. real physical cross-host migration** (do NOT treat this loopback
//! drill as a pass for physical host migration):
//! - Separate physical/VM hosts, independent power/kernel/disk failure domains, and crash/power-loss
//!   durability during copy.
//! - Real DNS, VIP, or IP endpoint cutover, resolver caching/TTL, and cross-host firewall/routing.
//! - External supervisor/systemd/Kubernetes auto-restart suppression fencing against cross-host
//!   dual-active startups.
//! - Cross-host network latency, partitions, or WAN/LAN transfer tooling (`rsync`/volume snapshots).

use super::*;
use hourwing_tablet_contract::{DEFAULT_MACRO_SEGMENTS, SLOTS_PER_MACRO_SEGMENT};

const CLUSTER_NAME: &str = "founding-move";
const ROUTE_KEY: &str = "move:founding";
const ROUTE: &str = "/r/move:founding";
const METRIC: &str = "founding_move_metric";
const METRIC_HELP: &str = "founding voter directory migration probe";
const METRIC_UNIT: &str = "1";
const TABLETS: u16 = 8;
const SERIES_COUNT: usize = 128;

type PersistedTree = BTreeMap<PathBuf, Vec<u8>>;
type PhysicalFences = BTreeMap<u64, (u64, u64, u64, u64)>;

struct WaveRecord {
    label: String,
    offset_secs: i64,
    base_value: u64,
}

struct ExpectedCluster<'a> {
    bin: &'a Path,
    membership_log_id: &'a Value,
    peer_addrs: &'a BTreeMap<u64, String>,
}

fn collect_tree(root: &Path, dir: &Path, skip_top_level_lock: bool, out: &mut PersistedTree) {
    let mut entries: Vec<_> = fs::read_dir(dir)
        .unwrap_or_else(|e| panic!("read dir {}: {e}", dir.display()))
        .map(|entry| entry.unwrap().path())
        .collect();
    entries.sort();
    for path in entries {
        let rel = path.strip_prefix(root).unwrap().to_path_buf();
        if skip_top_level_lock && rel == Path::new("tablet-process.lock") {
            continue;
        }
        let meta =
            fs::symlink_metadata(&path).unwrap_or_else(|e| panic!("stat {}: {e}", path.display()));
        if meta.is_dir() {
            collect_tree(root, &path, skip_top_level_lock, out);
        } else {
            assert!(
                meta.is_file(),
                "unexpected non-regular entry under {}: {}",
                root.display(),
                rel.display()
            );
            let bytes = fs::read(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
            assert!(
                out.insert(rel.clone(), bytes).is_none(),
                "duplicate path {}",
                rel.display()
            );
        }
    }
}

fn snapshot_tree(root: &Path, skip_top_level_lock: bool) -> PersistedTree {
    let mut tree = PersistedTree::new();
    collect_tree(root, root, skip_top_level_lock, &mut tree);
    tree
}

fn copy_persisted_disk_dir(src: &Path, dst: &Path, node_id: u64) -> PersistedTree {
    assert!(
        src.is_dir(),
        "source disk dir missing for node {node_id}: {}",
        src.display()
    );
    assert!(
        !dst.exists(),
        "destination disk dir for node {node_id} must be fresh: {}",
        dst.display()
    );

    let pre_snapshot = snapshot_tree(src, true);
    for required in [
        "tablet-identity.json",
        "tablet-enrolled",
        "raft-state.json",
        "cluster_meta.json",
    ] {
        assert!(
            pre_snapshot.contains_key(Path::new(required)),
            "node {node_id} source disk {} missing required file {required}",
            src.display()
        );
    }
    let pool_prefix = format!("node-{node_id}");
    assert!(
        pre_snapshot.keys().any(|rel| {
            rel.components()
                .next()
                .is_some_and(|c| c.as_os_str() == pool_prefix.as_str())
        }),
        "node {node_id} source disk {} missing storage pool directory {pool_prefix}/",
        src.display()
    );

    let identity: Value = serde_json::from_slice(&pre_snapshot[Path::new("tablet-identity.json")])
        .expect("parse persisted tablet-identity.json");
    assert_eq!(identity["node"], node_id, "persisted node id mismatch");
    assert_eq!(
        identity["manifest"]["cluster"], CLUSTER_NAME,
        "persisted cluster name mismatch"
    );

    fs::create_dir_all(dst)
        .unwrap_or_else(|e| panic!("create destination dir {}: {e}", dst.display()));
    for rel in pre_snapshot.keys() {
        let from = src.join(rel);
        let to = dst.join(rel);
        if let Some(parent) = to.parent() {
            fs::create_dir_all(parent)
                .unwrap_or_else(|e| panic!("create parent dir {}: {e}", parent.display()));
        }
        fs::copy(&from, &to)
            .unwrap_or_else(|e| panic!("copy {} -> {}: {e}", from.display(), to.display()));
    }

    let copied_snapshot = snapshot_tree(dst, true);
    assert_eq!(
        copied_snapshot,
        pre_snapshot,
        "copied disk tree {} diverged from source {}",
        dst.display(),
        src.display()
    );
    pre_snapshot
}

fn verify_node_ports_closed(node: &Node) {
    assert!(
        node.child.is_none(),
        "node {} still has a live child handle",
        node.id
    );
    assert!(
        TcpStream::connect_timeout(&node.external, Duration::from_millis(200)).is_err(),
        "node {} client listener {} still accepted a connection after exit",
        node.id,
        node.external
    );
    assert!(
        TcpStream::connect_timeout(&node.peer, Duration::from_millis(200)).is_err(),
        "node {} peer listener {} still accepted a connection after exit",
        node.id,
        node.peer
    );
    assert!(
        node.status().is_err(),
        "node {} peer RPC STATUS still responded after exit",
        node.id
    );
}

fn stop_node_and_verify_exit(node: &mut Node) -> u32 {
    #[cfg(unix)]
    let pid = {
        let mut child = node
            .child
            .take()
            .unwrap_or_else(|| panic!("node {} is already stopped", node.id));
        let pid = child.id();
        let sent = Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status()
            .expect("send SIGTERM to founding node");
        assert!(
            sent.success(),
            "failed to send SIGTERM to node {} (pid {pid}): {sent}",
            node.id
        );
        let exit = child.wait().expect("wait for stopped founding node");
        assert!(
            exit.success(),
            "planned SIGTERM stop of node {} (pid {pid}) failed: {exit}",
            node.id
        );
        pid
    };
    #[cfg(not(unix))]
    let pid = node.kill();

    verify_node_ports_closed(node);
    pid
}

fn encode_metric_metadata(raw: &mut Vec<u8>, family: &str, help: &str, unit: &str) {
    assert!(family.len() < 0x80 && help.len() < 0x80 && unit.len() < 0x80);
    let mut rec = vec![8, 2, 0x12, family.len() as u8];
    rec.extend_from_slice(family.as_bytes());
    rec.extend_from_slice(&[0x22, help.len() as u8]);
    rec.extend_from_slice(help.as_bytes());
    if !unit.is_empty() {
        rec.extend_from_slice(&[0x2a, unit.len() as u8]);
        rec.extend_from_slice(unit.as_bytes());
    }
    assert!(rec.len() < 0x80);
    raw.extend_from_slice(&[0x1a, rec.len() as u8]);
    raw.extend_from_slice(&rec);
}

fn register_route_with_retry(node: &Node, route: &str, label: &str) {
    eventually(label, || match push(node, route, &[]) {
        Err(_) | Ok((503, _)) => None,
        Ok((204, _)) => Some(()),
        Ok((status, body)) => panic!(
            "{label}: unexpected HTTP {status} registering {route}: {}",
            String::from_utf8_lossy(&body)
        ),
    });
}

fn write_acknowledged_wave(
    ingress: &Node,
    offset_secs: i64,
    base_value: u64,
    metadata: Option<(&str, &str, &str)>,
    label: &str,
) -> WaveRecord {
    let timestamp = TIME_MS + offset_secs * 1000;
    let mut raw = Vec::new();
    for id in 0..SERIES_COUNT {
        let id_str = id.to_string();
        encode_series(
            &mut raw,
            &[("__name__", METRIC), ("id", id_str.as_str())],
            &[Sample {
                timestamp,
                value: (base_value + id as u64) as f64,
            }],
        );
    }
    if let Some((family, help, unit)) = metadata {
        encode_metric_metadata(&mut raw, family, help, unit);
    }
    let body = snappy_compress(&raw);
    let path = format!("{ROUTE}/api/v1/write");
    eventually(label, || match ingress.http("POST", &path, &body) {
        Err(_) | Ok((503, _)) => None,
        Ok((204, _)) => Some(()),
        Ok((status, resp)) => panic!(
            "{label}: unexpected HTTP {status} writing through node {}: {}",
            ingress.id,
            String::from_utf8_lossy(&resp)
        ),
    });
    eprintln!(
        "founding-move acked wave={label} ingress=node-{} ts_ms={timestamp} series={SERIES_COUNT} base={base_value}",
        ingress.id
    );
    WaveRecord {
        label: label.to_owned(),
        offset_secs,
        base_value,
    }
}

fn status_cli_json(bin: &Path, node: &Node) -> Value {
    let url = format!("http://{}", node.external);
    let out = Command::new(bin)
        .args(["status", "--url", &url, "--json"])
        .output()
        .expect("run hourwing status --json");
    assert!(
        out.status.success(),
        "hourwing status --json against node {} failed: stdout={} stderr={}",
        node.id,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: Value = serde_json::from_slice(&out.stdout).unwrap_or_else(|e| {
        panic!(
            "parse hourwing status --json stdout from node {}: {e}\n{}",
            node.id,
            String::from_utf8_lossy(&out.stdout)
        )
    });
    assert_eq!(
        doc["status"], "success",
        "unexpected status envelope: {doc}"
    );
    doc["data"].clone()
}

fn assert_status_cli_human(bin: &Path, node: &Node) {
    let url = format!("http://{}", node.external);
    let out = Command::new(bin)
        .args(["status", "--url", &url])
        .output()
        .expect("run hourwing status");
    assert!(
        out.status.success(),
        "hourwing status against node {} failed: stdout={} stderr={}",
        node.id,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(
        text.contains(CLUSTER_NAME),
        "human status output from node {} missing cluster name {CLUSTER_NAME}:\n{text}",
        node.id
    );
}

fn assert_membership_unchanged(raft: &Value, expected_membership_log_id: &Value, context: &str) {
    assert_eq!(raft["members"], json!([1, 2, 3]), "{context}: {raft}");
    assert_eq!(raft["learners"], json!([]), "{context}: {raft}");
    assert_eq!(raft["removed_nodes"], json!([]), "{context}: {raft}");
    assert_eq!(raft["storage_nodes"], json!([1, 2, 3]), "{context}: {raft}");
    assert_eq!(raft["draining_nodes"], json!([]), "{context}: {raft}");
    assert_eq!(
        raft["applied_voter_configs"],
        json!([[1, 2, 3]]),
        "{context}: {raft}"
    );
    assert_eq!(
        &raft["membership_log_id"], expected_membership_log_id,
        "{context}: Raft membership_log_id changed unexpectedly: {raft}"
    );
    assert_eq!(raft["pending_removals"], json!([]), "{context}: {raft}");
    assert_eq!(raft["pending_handoff"], json!(false), "{context}: {raft}");
    assert!(raft["expansion"].is_null(), "{context}: {raft}");
}

fn assert_peer_addrs_unchanged(
    status_data: &Value,
    expected_peer_addrs: &BTreeMap<u64, String>,
    context: &str,
) {
    let listed: BTreeMap<u64, String> = status_data["nodes"]
        .as_array()
        .unwrap_or_else(|| panic!("{context}: missing nodes array: {status_data}"))
        .iter()
        .map(|entry| {
            (
                entry["node_id"].as_u64().unwrap(),
                entry["peer_addr"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    assert_eq!(
        &listed, expected_peer_addrs,
        "{context}: peer addresses drifted"
    );
}

fn node_held_tablets(status: &Value) -> BTreeSet<u64> {
    status["storage"]["tablets"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|replica| {
            let role = replica["role"].as_str()?.to_ascii_lowercase();
            matches!(role.as_str(), "primary" | "secondary")
                .then(|| replica["tablet"].as_u64())
                .flatten()
        })
        .collect()
}

struct FenceTimeoutDiagnostic {
    armed: bool,
    last: String,
}

impl Drop for FenceTimeoutDiagnostic {
    fn drop(&mut self) {
        if self.armed && thread::panicking() {
            eprintln!("physical RF=2 fence diagnostic on timeout: {}", self.last);
        }
    }
}

/// Verifies against the real persisted Raft catalog that `ROUTE_KEY` uses full
/// `DEFAULT_MACRO_SEGMENTS` shared width, every tablet owns an equal 512-slot span, and the
/// `SERIES_COUNT` (128) series routed via `select_shared_macro_subset` + `route_shared_slot`
/// hit every tablet in `1..=TABLETS` at least once.
fn assert_series_cover_all_tablets(scope: ScopeId, state: &Value) {
    let shared_k = u16::try_from(
        state["catalog"]["scope_placements"][scope.0.to_string()]["Shared"]["k"]
            .as_u64()
            .unwrap_or_else(|| {
                panic!(
                    "missing Shared placement width k for scope {}: {}",
                    scope.0, state["catalog"]["scope_placements"]
                )
            }),
    )
    .expect("shared_k fits u16");
    assert_eq!(
        shared_k, DEFAULT_MACRO_SEGMENTS,
        "expected full shared width {DEFAULT_MACRO_SEGMENTS} for {ROUTE_KEY:?}, got {shared_k}"
    );
    let subset = select_shared_macro_subset(scope, DEFAULT_MACRO_SEGMENTS, shared_k)
        .expect("select shared macro subset for founding-move route");
    assert_eq!(
        subset.len(),
        usize::from(DEFAULT_MACRO_SEGMENTS),
        "expected all {DEFAULT_MACRO_SEGMENTS} macro-segments, got {subset:?}"
    );

    let tablets = state["catalog"]["tablets"]
        .as_array()
        .expect("persisted catalog tablets array");
    assert_eq!(
        tablets.len(),
        usize::from(TABLETS),
        "expected {TABLETS} tablets in persisted catalog"
    );
    let expected_slots =
        u64::from(DEFAULT_MACRO_SEGMENTS) * u64::from(SLOTS_PER_MACRO_SEGMENT) / u64::from(TABLETS);
    let mut slot_ranges = Vec::with_capacity(usize::from(TABLETS));
    for tablet in tablets {
        let tid = tablet["tablet_id"].as_u64().unwrap();
        let start = tablet["slot_start"].as_u64().unwrap();
        let end = tablet["slot_end_inclusive"].as_u64().unwrap();
        assert_eq!(
            end - start + 1,
            expected_slots,
            "expected {expected_slots} slots on tablet {tid}: {tablet}"
        );
        slot_ranges.push((
            tid,
            u16::try_from(start).unwrap(),
            u16::try_from(end).unwrap(),
        ));
    }

    let mut hits: BTreeMap<u64, usize> = BTreeMap::new();
    for id in 0..SERIES_COUNT {
        let id_str = id.to_string();
        let canonical = [
            CanonicalLabel::new("__name__", METRIC).unwrap(),
            CanonicalLabel::new("id", id_str.as_str()).unwrap(),
        ];
        let slot = route_shared_slot(
            scope,
            &encode_canonical_label_bytes(&canonical),
            &subset,
            SLOTS_PER_MACRO_SEGMENT,
        )
        .unwrap()
        .0;
        let tid = slot_ranges
            .iter()
            .find_map(|&(tid, start, end)| (start..=end).contains(&slot).then_some(tid))
            .unwrap_or_else(|| panic!("no catalog tablet owns routed slot {slot}"));
        *hits.entry(tid).or_default() += 1;
    }
    for tid in 1..=u64::from(TABLETS) {
        assert!(
            hits.get(&tid).copied().unwrap_or(0) > 0,
            "real routing of {SERIES_COUNT} series for scope {} (shared_k={shared_k}) missed tablet {tid}: hits={hits:?}",
            scope.0
        );
    }
    eprintln!(
        "founding-move routing verified scope={} shared_k={shared_k} slots_per_tablet={expected_slots} series={SERIES_COUNT} hits={hits:?}",
        scope.0
    );
}

/// Verifies physical storage fences directly across all three nodes via peer RPC `STATUS`:
/// every tablet `1..=TABLETS` must have strictly one Primary and one Secondary on two distinct
/// founding nodes, with `durable == committed` and identical `(epoch, committed)` on both disks.
fn verify_physical_dual_replicas(nodes: &[Node], require_written: bool) -> PhysicalFences {
    let mut diag = FenceTimeoutDiagnostic {
        armed: true,
        last: "no poll completed".to_owned(),
    };
    eventually(
        "physical RF=2 dual-replica fences agree on all tablets",
        || {
            let mut primaries: BTreeMap<u64, (u64, u64, u64)> = BTreeMap::new();
            let mut secondaries: BTreeMap<u64, (u64, u64, u64)> = BTreeMap::new();
            let mut issues = Vec::new();
            for node in nodes {
                let Ok(status) = node.status() else {
                    issues.push(format!("node-{}:status_unreachable", node.id));
                    continue;
                };
                if status["storage"]["poisoned"] != false
                    || status["storage"]["maintenance"]["failed"] != false
                {
                    issues.push(format!(
                        "node-{}:unhealthy(poisoned={},maint_failed={})",
                        node.id,
                        status["storage"]["poisoned"],
                        status["storage"]["maintenance"]["failed"]
                    ));
                    continue;
                }
                let Some(tablets) = status["storage"]["tablets"].as_array() else {
                    issues.push(format!("node-{}:missing_storage_tablets", node.id));
                    continue;
                };
                for tablet in tablets {
                    let Some(role) = tablet["role"].as_str().map(str::to_ascii_lowercase) else {
                        issues.push(format!("node-{}:missing_role({tablet})", node.id));
                        continue;
                    };
                    let (Some(tid), Some(epoch), Some(durable), Some(committed)) = (
                        tablet["tablet"].as_u64(),
                        tablet["epoch"].as_u64(),
                        tablet["durable"].as_u64(),
                        tablet["committed"].as_u64(),
                    ) else {
                        issues.push(format!("node-{}:incomplete_fence({tablet})", node.id));
                        continue;
                    };
                    if durable != committed {
                        issues.push(format!(
                            "t{tid}:durable_ne_committed(node={},role={role},ep={epoch},durable={durable},committed={committed})",
                            node.id
                        ));
                        continue;
                    }
                    match role.as_str() {
                        "primary" => {
                            if let Some(prev) = primaries.insert(tid, (node.id, epoch, committed)) {
                                issues.push(format!(
                                    "t{tid}:duplicate_primary(prev={prev:?},cur=({},{epoch},{committed}))",
                                    node.id
                                ));
                            }
                        }
                        "secondary" => {
                            if let Some(prev) = secondaries.insert(tid, (node.id, epoch, committed))
                            {
                                issues.push(format!(
                                    "t{tid}:duplicate_secondary(prev={prev:?},cur=({},{epoch},{committed}))",
                                    node.id
                                ));
                            }
                        }
                        _ => {}
                    }
                }
            }
            let mut out = PhysicalFences::new();
            for tid in 1..=u64::from(TABLETS) {
                match (primaries.get(&tid), secondaries.get(&tid)) {
                    (Some(&(p_node, p_epoch, p_seq)), Some(&(s_node, s_epoch, s_seq))) => {
                        if p_node == s_node {
                            issues.push(format!("t{tid}:same_node(n{p_node})"));
                        } else if p_epoch != s_epoch || s_seq != p_seq {
                            issues.push(format!(
                                "t{tid}:replica_mismatch(p=n{p_node}@ep{p_epoch}/seq{p_seq},s=n{s_node}@ep{s_epoch}/seq{s_seq})"
                            ));
                        } else if require_written && p_seq == 0 {
                            issues.push(format!(
                                "t{tid}:zero_committed(p=n{p_node},s=n{s_node},ep={p_epoch})"
                            ));
                        } else {
                            out.insert(tid, (p_node, s_node, p_epoch, p_seq));
                        }
                    }
                    (None, sec) => {
                        issues.push(format!("t{tid}:missing_primary(s={sec:?})"));
                    }
                    (pri, None) => {
                        issues.push(format!("t{tid}:missing_secondary(p={pri:?})"));
                    }
                }
            }
            if !issues.is_empty() {
                diag.last = format!(
                    "require_written={require_written} issues=[{}] primaries={primaries:?} secondaries={secondaries:?}",
                    issues.join("; ")
                );
                return None;
            }
            diag.armed = false;
            Some(out)
        },
    )
}

fn wave_sum(base_value: u64) -> String {
    let n = SERIES_COUNT as u64;
    let sum = n * base_value + n * (n - 1) / 2;
    sum.to_string()
}

fn assert_export_and_query_readback(ingress: &Node, waves: &[WaveRecord], label: &str) {
    assert!(!waves.is_empty(), "{label}: expected at least one wave");
    let export_path = format!("{ROUTE}/api/v1/export?match%5B%5D={METRIC}");
    let export_bytes = eventually(&format!("{label}: export"), || {
        match ingress.http("GET", &export_path, &[]) {
            Err(_) | Ok((503, _)) => None,
            Ok((200, bytes)) => Some(bytes),
            Ok((status, body)) => panic!(
                "{label}: export returned HTTP {status}: {}",
                String::from_utf8_lossy(&body)
            ),
        }
    });
    let expected_timestamps: Vec<i64> = waves
        .iter()
        .map(|w| TIME_MS + w.offset_secs * 1000)
        .collect();
    let mut seen = BTreeSet::new();
    for line in String::from_utf8(export_bytes).unwrap().lines() {
        if line.trim().is_empty() {
            continue;
        }
        let row: Value = serde_json::from_str(line).unwrap();
        assert_eq!(row["metric"]["__name__"], METRIC, "{label}: {row}");
        let id: usize = row["metric"]["id"].as_str().unwrap().parse().unwrap();
        assert!(
            id < SERIES_COUNT && seen.insert(id),
            "{label}: unexpected or duplicate series id={id}"
        );
        assert_eq!(
            row["timestamps"],
            json!(expected_timestamps),
            "{label}: timestamp mismatch for series {id}"
        );
        let got_values = row["values"].as_array().unwrap();
        assert_eq!(
            got_values.len(),
            waves.len(),
            "{label}: value count mismatch for series {id}"
        );
        for (wave, got) in waves.iter().zip(got_values.iter()) {
            assert_eq!(
                got.as_f64().unwrap(),
                (wave.base_value + id as u64) as f64,
                "{label}: value mismatch for series {id} wave {}",
                wave.label
            );
        }
    }
    assert_eq!(
        seen.len(),
        SERIES_COUNT,
        "{label}: export missing series ({} of {SERIES_COUNT})",
        seen.len()
    );

    let sum_expr = format!("sum({METRIC})");
    for wave in [waves.first().unwrap(), waves.last().unwrap()] {
        let secs = TIME_MS / 1000 + wave.offset_secs;
        let expected = wave_sum(wave.base_value);
        let reply = eventually(
            &format!("{label}: query sum at wave {}", wave.label),
            || match query(ingress, ROUTE, &sum_expr, secs) {
                Err(_) | Ok((503, _)) => None,
                Ok(reply) => Some(reply),
            },
        );
        assert_eq!(
            query_values(ingress, ROUTE, &sum_expr, secs, reply),
            [expected],
            "{label}: PromQL sum mismatch at wave {}",
            wave.label
        );
    }

    let count_path = format!("{ROUTE}/api/v1/series/count");
    let count_body = eventually(&format!("{label}: series/count"), || {
        match ingress.http("GET", &count_path, &[]) {
            Err(_) | Ok((503, _)) => None,
            Ok((200, bytes)) => Some(bytes),
            Ok((status, body)) => panic!(
                "{label}: series/count returned HTTP {status}: {}",
                String::from_utf8_lossy(&body)
            ),
        }
    });
    assert_eq!(
        serde_json::from_slice::<Value>(&count_body).unwrap()["data"],
        json!([SERIES_COUNT]),
        "{label}: series/count mismatch"
    );

    let tsdb_path = format!("{ROUTE}/api/v1/status/tsdb");
    let tsdb_body = eventually(&format!("{label}: status/tsdb"), || {
        match ingress.http("GET", &tsdb_path, &[]) {
            Err(_) | Ok((503, _)) => None,
            Ok((200, bytes)) => Some(bytes),
            Ok((status, body)) => panic!(
                "{label}: status/tsdb returned HTTP {status}: {}",
                String::from_utf8_lossy(&body)
            ),
        }
    });
    let head_stats = &serde_json::from_slice::<Value>(&tsdb_body).unwrap()["data"]["headStats"];
    assert_eq!(
        head_stats["numSeries"], SERIES_COUNT,
        "{label}: headStats.numSeries mismatch: {head_stats}"
    );
    assert_eq!(
        head_stats["minTime"],
        TIME_MS + waves.first().unwrap().offset_secs * 1000,
        "{label}: headStats.minTime mismatch: {head_stats}"
    );
    assert_eq!(
        head_stats["maxTime"],
        TIME_MS + waves.last().unwrap().offset_secs * 1000,
        "{label}: headStats.maxTime mismatch: {head_stats}"
    );
}

fn assert_metadata_readback(
    ingress: &Node,
    expected_families: &[(String, String, String)],
    label: &str,
) {
    for (family, help, unit) in expected_families {
        let path = format!("{ROUTE}/api/v1/metadata?metric={family}");
        let body = eventually(&format!("{label}: metadata {family}"), || {
            match ingress.http("GET", &path, &[]) {
                Err(_) | Ok((503, _)) => None,
                Ok((200, bytes)) => Some(bytes),
                Ok((status, resp)) => panic!(
                    "{label}: metadata {family} returned HTTP {status}: {}",
                    String::from_utf8_lossy(&resp)
                ),
            }
        });
        let parsed: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            parsed["data"],
            json!({
                family: [{
                    "type": "gauge",
                    "help": help,
                    "unit": unit,
                }]
            }),
            "{label}: metadata mismatch for {family}"
        );
    }
}

fn assert_retained_originals_untouched(
    retained: &BTreeMap<u64, (PathBuf, PersistedTree)>,
    context: &str,
) {
    for (node_id, (old_disk, expected_tree)) in retained {
        let current = snapshot_tree(old_disk, true);
        assert_eq!(
            &current,
            expected_tree,
            "{context}: retained original disk for node {node_id} at {} was mutated",
            old_disk.display()
        );
    }
}

fn assert_cli_all_healthy_status(
    expected: &ExpectedCluster<'_>,
    ingress: &Node,
    expected_routes: &[String],
    expected_node_pids: &BTreeMap<u64, u64>,
    context: &str,
) {
    let data = status_cli_json(expected.bin, ingress);
    assert_status_cli_human(expected.bin, ingress);
    assert_eq!(data["cluster"], CLUSTER_NAME, "{context}: {data}");
    assert_eq!(data["mode"], "product", "{context}: {data}");
    assert_eq!(data["replication_factor"], 2, "{context}: {data}");
    assert_membership_unchanged(&data["raft"], expected.membership_log_id, context);
    assert_peer_addrs_unchanged(&data, expected.peer_addrs, context);

    let listed_nodes = data["nodes"].as_array().unwrap();
    assert_eq!(listed_nodes.len(), 3, "{context}: {data}");
    for entry in listed_nodes {
        let nid = entry["node_id"].as_u64().unwrap();
        assert_eq!(entry["reachable"], true, "{context}: node {nid}: {entry}");
        assert_eq!(entry["healthy"], true, "{context}: node {nid}: {entry}");
        assert_eq!(entry["poisoned"], false, "{context}: node {nid}: {entry}");
        assert_eq!(entry["draining"], false, "{context}: node {nid}: {entry}");
        if let Some(&expected_pid) = expected_node_pids.get(&nid) {
            assert_eq!(
                entry["pid"].as_u64(),
                Some(expected_pid),
                "{context}: node {nid} pid mismatch: {entry}"
            );
        }
    }

    let tablets = data["tablets"].as_array().unwrap();
    assert_eq!(
        tablets.len(),
        usize::from(TABLETS),
        "{context}: tablet count mismatch"
    );
    for t in tablets {
        assert_eq!(t["primary_healthy"], true, "{context}: {t}");
        assert_eq!(t["primary_caught_up"], true, "{context}: {t}");
        assert_eq!(t["secondary_healthy"], true, "{context}: {t}");
        assert_eq!(t["secondary_caught_up"], true, "{context}: {t}");
    }

    let reported_routes: BTreeSet<String> = data["routes"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|r| r["route_key"].as_str().map(str::to_owned))
        .collect();
    for route_key in expected_routes {
        assert!(
            reported_routes.contains(route_key),
            "{context}: route {route_key} missing from CLI status routes {reported_routes:?}"
        );
    }
}

#[test]
fn founding_voters_sequential_data_dir_move_preserves_identity_metadata_and_readback() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let moved_root = root.join("moved-root");

    let (mut nodes, tls, config) = prepare_storage_cluster_named(
        root,
        json!({
            "cluster": CLUSTER_NAME,
            "route_key_shared_k": {(ROUTE_KEY): DEFAULT_MACRO_SEGMENTS}
        }),
        3,
        TABLETS,
        |peer| json!(peer),
    );
    for node in &mut nodes {
        node.start(&config, true);
    }
    wait_for_ready_ingresses(&nodes);

    let bin = config.with_file_name("hourwing-test-server");
    let initial_manifest_bytes = fs::read(&config).unwrap();
    let initial_tls_snapshot = snapshot_tree(&tls, false);
    let expected_peer_addrs: BTreeMap<u64, String> =
        nodes.iter().map(|n| (n.id, n.peer.to_string())).collect();

    register_route_with_retry(&nodes[0], ROUTE, "register initial founding-move route");
    let mut expected_routes = vec![ROUTE_KEY.to_owned()];

    let (initial_leader, initial_membership_log_id, initial_scope, initial_raft) =
        eventually("initial 3-voter catalog convergence", || {
            let states: Vec<_> = nodes
                .iter()
                .map(|n| n.status().ok())
                .collect::<Option<_>>()?;
            let leader = states[0]["raft"]["leader"].as_u64()?;
            let term = states[0]["raft"]["term"].as_u64()?;
            let catalog_ver = states[0]["raft"]["catalog_version"].as_u64()?;
            let mem_log_id = states[0]["raft"]["membership_log_id"].clone();
            if mem_log_id.is_null() {
                return None;
            }
            let agreed = states.iter().all(|s| {
                s["raft"]["leader"] == leader
                    && s["raft"]["term"] == term
                    && s["raft"]["catalog_version"] == catalog_ver
                    && s["raft"]["members"] == json!([1, 2, 3])
                    && s["raft"]["routes"][ROUTE_KEY].is_number()
            });
            if !agreed {
                return None;
            }
            let disk_state = raft_disk_state(&nodes[0]);
            let sid = disk_state["catalog"]["route_key_to_scope"][ROUTE_KEY].as_u64()?;
            let disk_ver = disk_state["catalog"]["catalog_version"].as_u64()?;
            if disk_ver < catalog_ver {
                return None;
            }
            Some((
                leader,
                mem_log_id,
                ScopeId(u32::try_from(sid).unwrap()),
                disk_state,
            ))
        });
    assert_series_cover_all_tablets(initial_scope, &initial_raft);

    let mut waves = Vec::new();
    let mut expected_metadata = vec![(
        METRIC.to_owned(),
        METRIC_HELP.to_owned(),
        METRIC_UNIT.to_owned(),
    )];
    waves.push(write_acknowledged_wave(
        &nodes[0],
        0,
        1_000,
        Some((METRIC, METRIC_HELP, METRIC_UNIT)),
        "wave-0-seed",
    ));
    for node in &nodes {
        assert!(
            node.dir.join("disk/cluster_meta.json").is_file(),
            "node {} missing cluster_meta.json after initial metadata write",
            node.id
        );
    }

    wait_for_dual_coverage(&nodes[0], "initial 3-voter dual coverage");
    let _initial_fences = verify_physical_dual_replicas(&nodes, true);
    let mut current_pids: BTreeMap<u64, u64> = nodes
        .iter()
        .map(|n| (n.id, u64::from(n.child.as_ref().unwrap().id())))
        .collect();
    let expected_cluster = ExpectedCluster {
        bin: &bin,
        membership_log_id: &initial_membership_log_id,
        peer_addrs: &expected_peer_addrs,
    };
    assert_cli_all_healthy_status(
        &expected_cluster,
        &nodes[0],
        &expected_routes,
        &current_pids,
        "initial baseline",
    );
    assert_export_and_query_readback(&nodes[1], &waves, "initial baseline");
    assert_metadata_readback(&nodes[2], &expected_metadata, "initial baseline");

    // Rotate all three founding voters one by one, starting with the initial Raft leader.
    let move_order = [
        initial_leader,
        initial_leader % 3 + 1,
        (initial_leader + 1) % 3 + 1,
    ];
    assert_eq!(BTreeSet::from(move_order), BTreeSet::from([1, 2, 3]));

    let mut retained_originals: BTreeMap<u64, (PathBuf, PersistedTree)> = BTreeMap::new();

    for (step_idx, target_id) in move_order.into_iter().enumerate() {
        let step = step_idx + 1;
        let idx = (target_id - 1) as usize;
        let survivor_idxs: Vec<usize> = (0..3).filter(|&i| i != idx).collect();
        let survivor_a = survivor_idxs[0];
        let survivor_b = survivor_idxs[1];

        let old_disk = nodes[idx].dir.join("disk");
        let old_disk_canon = old_disk.canonicalize().unwrap();
        let pre_status = nodes[idx].status().unwrap();
        let pre_tablets = node_held_tablets(&pre_status);
        let pre_applied = pre_status["raft"]["applied"]["index"].as_u64().unwrap();
        assert!(
            !pre_tablets.is_empty(),
            "step {step}: founding voter node {target_id} held no tablets before move"
        );
        let pre_fences = verify_physical_dual_replicas(&nodes, true);

        // 1. Stop old process cleanly and verify exit (strictly no dual-active).
        let old_pid = stop_node_and_verify_exit(&mut nodes[idx]);
        eprintln!(
            "founding-move step={step} stage=old_exited node={target_id} old_pid={old_pid} old_disk={}",
            old_disk_canon.display()
        );

        // 2. Verify the other two founding voters keep Raft majority and accept writes + routes.
        let down_leader = eventually(
            &format!("step {step}: two surviving voters keep Raft majority"),
            || {
                let st_a = nodes[survivor_a].status().ok()?;
                let st_b = nodes[survivor_b].status().ok()?;
                let leader = st_a["raft"]["leader"].as_u64()?;
                let term = st_a["raft"]["term"].as_u64()?;
                let cat = st_a["raft"]["catalog_version"].as_u64()?;
                (leader != target_id
                    && (leader == nodes[survivor_a].id || leader == nodes[survivor_b].id)
                    && st_b["raft"]["leader"] == leader
                    && st_b["raft"]["term"] == term
                    && st_b["raft"]["catalog_version"] == cat
                    && st_a["raft"]["members"] == json!([1, 2, 3])
                    && st_a["raft"]["learners"] == json!([])
                    && st_a["raft"]["removed_nodes"] == json!([]))
                .then_some(leader)
            },
        );
        let down_cli = status_cli_json(&bin, &nodes[survivor_a]);
        assert_eq!(down_cli["cluster"], CLUSTER_NAME);
        assert_eq!(down_cli["mode"], "product");
        assert_eq!(down_cli["replication_factor"], 2);
        let cli_down_leader = down_cli["raft"]["leader"]
            .as_u64()
            .expect("surviving majority must report a Raft leader");
        assert!(
            cli_down_leader != target_id
                && (cli_down_leader == nodes[survivor_a].id
                    || cli_down_leader == nodes[survivor_b].id),
            "step {step}: CLI leader {cli_down_leader} not in surviving voters ({}, {}), observed {down_leader}",
            nodes[survivor_a].id,
            nodes[survivor_b].id
        );
        assert_membership_unchanged(
            &down_cli["raft"],
            &initial_membership_log_id,
            &format!("step {step} while node {target_id} stopped"),
        );
        assert_peer_addrs_unchanged(
            &down_cli,
            &expected_peer_addrs,
            &format!("step {step} while node {target_id} stopped"),
        );
        let down_nodes = down_cli["nodes"].as_array().unwrap();
        let stopped_entry = down_nodes
            .iter()
            .find(|n| n["node_id"] == target_id)
            .unwrap();
        assert_eq!(
            stopped_entry["reachable"], false,
            "step {step}: stopped node {target_id} must be reported unreachable: {stopped_entry}"
        );
        for s_idx in [survivor_a, survivor_b] {
            let sid = nodes[s_idx].id;
            let entry = down_nodes.iter().find(|n| n["node_id"] == sid).unwrap();
            assert_eq!(entry["reachable"], true, "step {step}: survivor {sid}");
            assert_eq!(entry["healthy"], true, "step {step}: survivor {sid}");
            assert_eq!(entry["poisoned"], false, "step {step}: survivor {sid}");
        }

        let down_route_key = format!("move:down-step-{step}");
        let down_route_path = format!("/r/{down_route_key}");
        register_route_with_retry(
            &nodes[survivor_a],
            &down_route_path,
            &format!("step {step}: register route while node {target_id} stopped"),
        );
        expected_routes.push(down_route_key.clone());

        let down_offset = (waves.len() as i64) * 10;
        let down_base = (waves.len() as u64 + 1) * 1_000;
        waves.push(write_acknowledged_wave(
            &nodes[survivor_a],
            down_offset,
            down_base,
            None,
            &format!("step-{step}-while-node-{target_id}-down"),
        ));
        assert_export_and_query_readback(
            &nodes[survivor_b],
            &waves,
            &format!("step {step} readback while node {target_id} stopped"),
        );
        assert_metadata_readback(
            &nodes[survivor_b],
            &expected_metadata,
            &format!("step {step} metadata while node {target_id} stopped"),
        );

        // 3. Copy persisted disk data to an independent root under temp.path(), keeping original.
        let new_dir = moved_root.join(format!("node-{target_id}"));
        let new_disk = new_dir.join("disk");
        let pre_snapshot = copy_persisted_disk_dir(&old_disk, &new_disk, target_id);
        // Check the stopped copy before its first open can repair or catch up anything.
        let copied = read_raft_disk_state(&new_disk).expect("read copied voter Raft state");
        let copied_applied = copied["last_applied_log"]["index"].as_u64().unwrap();
        assert!(
            copied_applied >= pre_applied,
            "step {step}: copied voter {target_id} regressed from {pre_applied} to {copied_applied}"
        );
        let copied_routes = &copied["catalog"]["route_key_to_scope"];
        assert_eq!(copied_routes[ROUTE_KEY], initial_scope.0);
        assert!(copied_routes.get(&down_route_key).is_none());
        let copied_files = pre_snapshot.len();
        retained_originals.insert(target_id, (old_disk, pre_snapshot));
        eprintln!(
            "founding-move step={step} stage=persisted_copy_verified node={target_id} files={copied_files} dst={}",
            new_disk.display()
        );

        // 4. Start new process from moved root with original node ID, fixed peer addr & TLS dir.
        nodes[idx].dir = new_dir;
        nodes[idx].start(&config, false);
        wait_for_ready_ingresses(&nodes);

        let new_disk_canon = new_disk.canonicalize().unwrap();
        assert_ne!(
            new_disk_canon, old_disk_canon,
            "step {step}: moved disk dir must differ from original"
        );

        // 5. Wait for Raft catch-up, membership verification, and real two-replica storage catch-up.
        let moved_status = eventually(
            &format!("step {step}: moved node {target_id} catches up Raft catalog"),
            || {
                let states: Vec<_> = nodes
                    .iter()
                    .map(|n| n.status().ok())
                    .collect::<Option<_>>()?;
                let leader = states[0]["raft"]["leader"].as_u64()?;
                let term = states[0]["raft"]["term"].as_u64()?;
                let cat = states[0]["raft"]["catalog_version"].as_u64()?;
                let applied = &states[0]["raft"]["applied"];
                let converged = states.iter().all(|s| {
                    s["raft"]["leader"] == leader
                        && s["raft"]["term"] == term
                        && s["raft"]["catalog_version"] == cat
                        && &s["raft"]["applied"] == applied
                });
                let has_down_route = states[idx]["raft"]["routes"][&down_route_key].is_number();
                (converged && has_down_route).then(|| states[idx].clone())
            },
        );
        let new_pid = moved_status["storage"]["pid"].as_u64().unwrap();
        assert_ne!(
            new_pid,
            u64::from(old_pid),
            "step {step}: moved node {target_id} must run in a new OS process"
        );
        assert_eq!(moved_status["storage"]["node"], target_id);
        assert_eq!(
            moved_status["storage"]["directory"].as_str().unwrap(),
            new_disk_canon.to_str().unwrap(),
            "step {step}: moved node {target_id} not serving from moved data directory"
        );
        assert_eq!(moved_status["storage"]["poisoned"], false);
        assert_eq!(moved_status["storage"]["maintenance"]["failed"], false);
        assert_membership_unchanged(
            &moved_status["raft"],
            &initial_membership_log_id,
            &format!("step {step} after moved node {target_id} rejoined Raft"),
        );
        current_pids.insert(target_id, new_pid);

        let caught_up = wait_for_dual_coverage(
            &nodes[idx],
            &format!("step {step}: dual coverage after moving node {target_id}"),
        );
        let reported = moved_status["raft"]["applied"]["index"].as_u64().unwrap();
        let observed = caught_up["last_applied_log"]["index"].as_u64().unwrap();
        assert!(
            observed >= reported && reported > copied_applied,
            "step {step}: voter {target_id} applied index on copy={copied_applied}, after rejoin={reported}, live image={observed}"
        );
        assert_eq!(
            caught_up["catalog"]["route_key_to_scope"][&down_route_key],
            moved_status["raft"]["routes"][&down_route_key],
            "step {step}: moved voter {target_id} live image lacks the route it missed"
        );
        let caught_up_fences = verify_physical_dual_replicas(&nodes, true);
        for tid in 1..=u64::from(TABLETS) {
            assert!(
                caught_up_fences[&tid].3 > pre_fences[&tid].3,
                "step {step}: tablet {tid} committed seq did not advance ({} -> {})",
                pre_fences[&tid].3,
                caught_up_fences[&tid].3
            );
        }
        let post_tablets = node_held_tablets(&nodes[idx].status().unwrap());
        assert!(
            pre_tablets.is_subset(&post_tablets),
            "step {step}: moved node {target_id} did not reclaim its tablets (pre={pre_tablets:?}, post={post_tablets:?})"
        );
        let repair = nodes[idx].status().unwrap()["storage"]["repair"].clone();
        assert!(
            repair["enrollments_kept"].as_u64().unwrap_or(0) >= pre_tablets.len() as u64,
            "step {step}: expected moved node {target_id} to keep copied local history: {repair}"
        );
        assert_eq!(
            repair["enrollments_fresh"], 0,
            "step {step}: moved node {target_id} unexpectedly rebuilt fresh replicas: {repair}"
        );
        eprintln!(
            "founding-move step={step} stage=dual_replica_caught_up node={target_id} new_pid={new_pid} new_disk={} repair={repair}",
            new_disk_canon.display()
        );

        // Write a post-move wave + new metadata through the moved node itself.
        let step_meta_family = format!("founding_move_step_{step}_meta");
        let step_meta_help = format!("persisted after moving node {target_id}");
        let post_offset = (waves.len() as i64) * 10;
        let post_base = (waves.len() as u64 + 1) * 1_000;
        waves.push(write_acknowledged_wave(
            &nodes[idx],
            post_offset,
            post_base,
            Some((&step_meta_family, &step_meta_help, METRIC_UNIT)),
            &format!("step-{step}-post-move-node-{target_id}"),
        ));
        expected_metadata.push((
            step_meta_family.clone(),
            step_meta_help,
            METRIC_UNIT.to_owned(),
        ));

        let post_write_fences = verify_physical_dual_replicas(&nodes, true);
        for tid in 1..=u64::from(TABLETS) {
            assert!(
                post_write_fences[&tid].3 > caught_up_fences[&tid].3,
                "step {step}: post-move write did not advance tablet {tid}"
            );
        }

        // Verify persisted metadata landed in the moved disk (while originals stay frozen).
        let persisted_meta: Value =
            serde_json::from_slice(&fs::read(new_disk.join("cluster_meta.json")).unwrap())
                .expect("parse moved node cluster_meta.json");
        assert!(
            persisted_meta["metadata_by_scope"]
                .as_object()
                .unwrap()
                .values()
                .any(|scope| scope.get(&step_meta_family).is_some()),
            "step {step}: moved node {target_id} did not persist {step_meta_family} into {}",
            new_disk.display()
        );

        let step_context = format!("step {step} post-move node {target_id}");
        assert_cli_all_healthy_status(
            &expected_cluster,
            &nodes[idx],
            &expected_routes,
            &current_pids,
            &step_context,
        );
        assert_export_and_query_readback(&nodes[idx], &waves, &step_context);
        assert_export_and_query_readback(
            &nodes[survivor_a],
            &waves,
            &format!("{step_context} via peer"),
        );
        assert_metadata_readback(&nodes[idx], &expected_metadata, &step_context);
        assert_metadata_readback(
            &nodes[survivor_a],
            &expected_metadata,
            &format!("{step_context} via peer"),
        );
        assert_retained_originals_untouched(&retained_originals, &step_context);
    }

    // All 3 founding voters now run exclusively under `moved_root` with untouched manifest & TLS.
    assert_eq!(retained_originals.len(), 3);
    let moved_root_canon = moved_root.canonicalize().unwrap();
    for node in &nodes {
        let dir = PathBuf::from(
            node.status().unwrap()["storage"]["directory"]
                .as_str()
                .unwrap(),
        );
        assert!(
            dir.starts_with(&moved_root_canon),
            "node {} is not running under moved_root {}: {}",
            node.id,
            moved_root_canon.display(),
            dir.display()
        );
    }
    assert_eq!(
        fs::read(&config).unwrap(),
        initial_manifest_bytes,
        "manifest.json was modified during founding voter moves"
    );
    assert_eq!(
        snapshot_tree(&tls, false),
        initial_tls_snapshot,
        "peer TLS certificates or private keys were modified during founding voter moves"
    );

    // Final full cold restart strictly from the moved roots (no dependency on old process-* dirs).
    for node in &mut nodes {
        node.kill();
        verify_node_ports_closed(node);
    }
    for node in &mut nodes {
        node.start(&config, false);
    }
    wait_for_ready_ingresses(&nodes);

    let restarted_pids: BTreeMap<u64, u64> = nodes
        .iter()
        .map(|n| (n.id, u64::from(n.child.as_ref().unwrap().id())))
        .collect();
    eventually("restarted moved founding cluster elects leader", || {
        let states: Vec<_> = nodes
            .iter()
            .map(|n| n.status().ok())
            .collect::<Option<_>>()?;
        let leader = states[0]["raft"]["leader"].as_u64()?;
        let term = states[0]["raft"]["term"].as_u64()?;
        let cat = states[0]["raft"]["catalog_version"].as_u64()?;
        states
            .iter()
            .all(|s| {
                s["raft"]["leader"] == leader
                    && s["raft"]["term"] == term
                    && s["raft"]["catalog_version"] == cat
                    && s["raft"]["members"] == json!([1, 2, 3])
            })
            .then_some(())
    });
    wait_for_dual_coverage(&nodes[0], "dual coverage after cold restart on moved roots");
    let _post_restart_fences = verify_physical_dual_replicas(&nodes, true);

    let final_offset = (waves.len() as i64) * 10;
    let final_base = (waves.len() as u64 + 1) * 1_000;
    waves.push(write_acknowledged_wave(
        &nodes[2],
        final_offset,
        final_base,
        None,
        "final-post-cold-restart",
    ));
    let _final_fences = verify_physical_dual_replicas(&nodes, true);

    for node in &nodes {
        let ctx = format!("final post-cold-restart on node {}", node.id);
        assert_cli_all_healthy_status(
            &expected_cluster,
            node,
            &expected_routes,
            &restarted_pids,
            &ctx,
        );
        assert_export_and_query_readback(node, &waves, &ctx);
        assert_metadata_readback(node, &expected_metadata, &ctx);
    }
    assert_retained_originals_untouched(&retained_originals, "final post-cold-restart");
    assert_eq!(
        snapshot_tree(&tls, false),
        initial_tls_snapshot,
        "peer TLS directory changed after final cold restart"
    );
}
