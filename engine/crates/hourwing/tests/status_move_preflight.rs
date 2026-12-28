// SPDX-License-Identifier: Apache-2.0
//! End-to-end offline and loopback-HTTP regression tests for
//! `hourwing status --move-preflight-node ID` (founding-voter host move preflight).

use serde_json::{json, Value};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::Path;
use std::process::{Command, Output};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

#[derive(Clone, Debug)]
struct RecordedRequest {
    method: String,
    path: String,
    authorization: Option<String>,
}

struct MockStatusServer {
    url: String,
    recorded: Arc<Mutex<Vec<RecordedRequest>>>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MockStatusServer {
    fn spawn(status_line: &'static str, body: Value, expected_requests: usize) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
        let addr = listener.local_addr().expect("listener local_addr");
        let recorded = Arc::new(Mutex::new(Vec::new()));
        let recorded_srv = Arc::clone(&recorded);
        let body_bytes = serde_json::to_vec(&body).expect("serialize status payload");

        let handle = thread::spawn(move || {
            for _ in 0..expected_requests {
                let (mut stream, _) = listener.accept().expect("accept client");
                let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                let mut buf = [0u8; 4096];
                let n = stream.read(&mut buf).expect("read request");
                let req_text = String::from_utf8_lossy(&buf[..n]);
                let mut lines = req_text.lines();
                let first = lines.next().unwrap_or("");
                let mut parts = first.split_whitespace();
                let method = parts.next().unwrap_or("").to_owned();
                let path = parts.next().unwrap_or("").to_owned();
                let authorization = lines.find_map(|line| {
                    let (k, v) = line.split_once(':')?;
                    if k.eq_ignore_ascii_case("authorization") {
                        Some(v.trim().to_owned())
                    } else {
                        None
                    }
                });
                recorded_srv.lock().unwrap().push(RecordedRequest {
                    method,
                    path,
                    authorization,
                });

                let header = format!(
                    "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body_bytes.len()
                );
                stream.write_all(header.as_bytes()).expect("write header");
                stream.write_all(&body_bytes).expect("write body");
            }
        });

        Self {
            url: format!("http://{addr}"),
            recorded,
            handle: Some(handle),
        }
    }

    fn finish(mut self) -> Vec<RecordedRequest> {
        if let Some(h) = self.handle.take() {
            h.join().expect("join mock status server");
        }
        self.recorded.lock().unwrap().clone()
    }
}

fn run_hourwing(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_hourwing"))
        .args(args)
        .output()
        .expect("execute hourwing binary")
}

fn parse_stdout_json(out: &Output) -> Value {
    let text = String::from_utf8_lossy(&out.stdout);
    serde_json::from_str(&text).unwrap_or_else(|e| {
        panic!(
            "failed to parse stdout JSON ({e}); stdout={text:?}; stderr={:?}",
            String::from_utf8_lossy(&out.stderr)
        )
    })
}

fn check_status<'a>(report: &'a Value, id: &str) -> &'a str {
    report["checks"]
        .as_array()
        .expect("checks array")
        .iter()
        .find(|c| c["id"].as_str() == Some(id))
        .unwrap_or_else(|| panic!("missing check '{id}' in report: {report}"))["status"]
        .as_str()
        .expect("check status string")
}

fn write_status_file(dir: &Path, name: &str, doc: &Value) -> String {
    let path = dir.join(name);
    let bytes = serde_json::to_vec_pretty(doc).expect("serialize status file");
    std::fs::write(&path, bytes).expect("write status file");
    path.to_str().expect("utf-8 temp path").to_owned()
}

/// Realistic `GET /api/v1/status/cluster` payload matching `ClusterRuntime::cluster_status_json()`.
fn realistic_healthy_dns_cluster_status() -> Value {
    json!({
        "status": "success",
        "data": {
            "cluster": "prod-west-01",
            "mode": "product",
            "replication_factor": 2,
            "durability": "two replicas: a write is acknowledged after fdatasync on two storage nodes",
            "allocator": "jemalloc",
            "self": {
                "node_id": 2,
                "role": "all",
                "pid": 4102,
                "uptime_seconds": 86400,
                "rss_bytes": 1073741824u64,
                "host": {
                    "vcpus": 8,
                    "memory_total_bytes": 34359738368u64,
                    "cpu_model": "Test CPU",
                    "cpu_vendor": "TestVendor",
                    "arch": "x86_64"
                },
                "healthy": true,
                "storage_poisoned": false,
                "retention_period_ms": 604800000u64,
                "self_monitoring": {
                    "enabled": true,
                    "route_key": "hourwing-internal",
                    "interval_ms": 15000u64
                },
                "metrics": {
                    "write_requests": 1200,
                    "write_errors": 0,
                    "write_rejected": 0,
                    "samples_ingested": 240000,
                    "query_requests": 95,
                    "query_errors": 0,
                    "pushdown_queries_executed": 40,
                    "fallback_queries_executed": 0
                }
            },
            "summary": {
                "total_active_series": 15000,
                "active_series_by_route": [
                    {"route_key": "default", "scope_id": 0, "active_series": 15000}
                ],
                "storage_host": {
                    "vcpus": 8,
                    "memory_total_bytes": 34359738368u64,
                    "cpu_model": "Test CPU",
                    "cpu_vendor": "TestVendor",
                    "arch": "x86_64"
                },
                "gateway_host": {
                    "vcpus": 8,
                    "memory_total_bytes": 34359738368u64,
                    "cpu_model": "Test CPU",
                    "cpu_vendor": "TestVendor",
                    "arch": "x86_64"
                }
            },
            "raft": {
                "leader": 2,
                "term": 5,
                "catalog_version": 31,
                "cluster_version": 1,
                "members": [1, 2, 3],
                "learners": [],
                "storage_nodes": [1, 2, 3],
                "draining_nodes": [],
                "removed_nodes": [],
                "expansion": null,
                "slow_disk": {
                    "suspect_nodes": [],
                    "evacuating_nodes": [],
                    "migrations_triggered": 0
                },
                "disk_watermarks": {
                    "high_percent": 80,
                    "critical_percent": 90,
                    "high_nodes": [],
                    "critical_nodes": [],
                    "unknown_nodes": [],
                    "evacuations_triggered": 0,
                    "nodes": {
                        "1": {"total_bytes": 1000000, "available_bytes": 750000, "used_percent": 25.0, "state": "ok"},
                        "2": {"total_bytes": 1000000, "available_bytes": 740000, "used_percent": 26.0, "state": "ok"},
                        "3": {"total_bytes": 1000000, "available_bytes": 730000, "used_percent": 27.0, "state": "ok"}
                    }
                },
                "blocked_reason": null,
                "applied_voter_configs": [[1, 2, 3]],
                "membership_log_id": {"leader_id": {"term": 5, "node_id": 2}, "index": 18},
                "pending_removals": [],
                "pending_handoff": false
            },
            "nodes": [
                {
                    "node_id": 1,
                    "peer_addr": "hw-node-1.prod.internal:9301",
                    "role": "all",
                    "reachable": true,
                    "healthy": true,
                    "draining": false,
                    "is_raft_leader": false,
                    "poisoned": false,
                    "disk": {"total_bytes": 1000000, "available_bytes": 750000, "used_percent": 25.0, "state": "ok"},
                    "pid": 4101,
                    "uptime_seconds": 86400,
                    "rss_bytes": 1073741824u64,
                    "active_series": 5000,
                    "host": {"vcpus": 8, "memory_total_bytes": 34359738368u64, "arch": "x86_64"},
                    "primary_tablets": 2,
                    "secondary_tablets": 2,
                    "active_wal_segment": 4,
                    "closed_wal_segments": 1,
                    "retention_period_ms": 604800000u64,
                    "maintenance": {"compactions": 3, "expired_parts": 0, "failed": false},
                    "repair": {"stalled_installations": []},
                    "metrics": null,
                    "build": {"release": "0.1.0"}
                },
                {
                    "node_id": 2,
                    "peer_addr": "hw-node-2.prod.internal:9301",
                    "role": "all",
                    "reachable": true,
                    "healthy": true,
                    "draining": false,
                    "is_raft_leader": true,
                    "poisoned": false,
                    "disk": {"total_bytes": 1000000, "available_bytes": 740000, "used_percent": 26.0, "state": "ok"},
                    "pid": 4102,
                    "uptime_seconds": 86400,
                    "rss_bytes": 1073741824u64,
                    "active_series": 5000,
                    "host": {"vcpus": 8, "memory_total_bytes": 34359738368u64, "arch": "x86_64"},
                    "primary_tablets": 2,
                    "secondary_tablets": 2,
                    "active_wal_segment": 4,
                    "closed_wal_segments": 1,
                    "retention_period_ms": 604800000u64,
                    "maintenance": {"compactions": 3, "expired_parts": 0, "failed": false},
                    "repair": {"stalled_installations": []},
                    "metrics": null,
                    "build": {"release": "0.1.0"}
                },
                {
                    "node_id": 3,
                    "peer_addr": "hw-node-3.prod.internal:9301",
                    "role": "all",
                    "reachable": true,
                    "healthy": true,
                    "draining": false,
                    "is_raft_leader": false,
                    "poisoned": false,
                    "disk": {"total_bytes": 1000000, "available_bytes": 730000, "used_percent": 27.0, "state": "ok"},
                    "pid": 4103,
                    "uptime_seconds": 86400,
                    "rss_bytes": 1073741824u64,
                    "active_series": 5000,
                    "host": {"vcpus": 8, "memory_total_bytes": 34359738368u64, "arch": "x86_64"},
                    "primary_tablets": 2,
                    "secondary_tablets": 2,
                    "active_wal_segment": 4,
                    "closed_wal_segments": 1,
                    "retention_period_ms": 604800000u64,
                    "maintenance": {"compactions": 3, "expired_parts": 0, "failed": false},
                    "repair": {"stalled_installations": []},
                    "metrics": null,
                    "build": {"release": "0.1.0"}
                }
            ],
            "tablets": [
                {
                    "scope_group": 0,
                    "tablet_id": 1,
                    "slot_start": 0,
                    "slot_end": 10922,
                    "epoch": 2,
                    "primary_node": 1,
                    "primary_healthy": true,
                    "primary_caught_up": true,
                    "primary_lease_valid": true,
                    "primary_committed_seq": 50,
                    "secondary_node": 2,
                    "secondary_healthy": true,
                    "secondary_caught_up": true,
                    "secondary_backfill_started": false,
                    "secondary_committed_seq": 50
                },
                {
                    "scope_group": 0,
                    "tablet_id": 2,
                    "slot_start": 10923,
                    "slot_end": 21844,
                    "epoch": 2,
                    "primary_node": 2,
                    "primary_healthy": true,
                    "primary_caught_up": true,
                    "primary_lease_valid": true,
                    "primary_committed_seq": 50,
                    "secondary_node": 3,
                    "secondary_healthy": true,
                    "secondary_caught_up": true,
                    "secondary_backfill_started": false,
                    "secondary_committed_seq": 50
                },
                {
                    "scope_group": 0,
                    "tablet_id": 3,
                    "slot_start": 21845,
                    "slot_end": 32766,
                    "epoch": 2,
                    "primary_node": 3,
                    "primary_healthy": true,
                    "primary_caught_up": true,
                    "primary_lease_valid": true,
                    "primary_committed_seq": 50,
                    "secondary_node": 1,
                    "secondary_healthy": true,
                    "secondary_caught_up": true,
                    "secondary_backfill_started": false,
                    "secondary_committed_seq": 50
                },
                {
                    "scope_group": 0,
                    "tablet_id": 4,
                    "slot_start": 32767,
                    "slot_end": 43688,
                    "epoch": 2,
                    "primary_node": 1,
                    "primary_healthy": true,
                    "primary_caught_up": true,
                    "primary_lease_valid": true,
                    "primary_committed_seq": 50,
                    "secondary_node": 3,
                    "secondary_healthy": true,
                    "secondary_caught_up": true,
                    "secondary_backfill_started": false,
                    "secondary_committed_seq": 50
                },
                {
                    "scope_group": 0,
                    "tablet_id": 5,
                    "slot_start": 43689,
                    "slot_end": 54610,
                    "epoch": 2,
                    "primary_node": 2,
                    "primary_healthy": true,
                    "primary_caught_up": true,
                    "primary_lease_valid": true,
                    "primary_committed_seq": 50,
                    "secondary_node": 1,
                    "secondary_healthy": true,
                    "secondary_caught_up": true,
                    "secondary_backfill_started": false,
                    "secondary_committed_seq": 50
                },
                {
                    "scope_group": 0,
                    "tablet_id": 6,
                    "slot_start": 54611,
                    "slot_end": 65535,
                    "epoch": 2,
                    "primary_node": 3,
                    "primary_healthy": true,
                    "primary_caught_up": true,
                    "primary_lease_valid": true,
                    "primary_committed_seq": 50,
                    "secondary_node": 2,
                    "secondary_healthy": true,
                    "secondary_caught_up": true,
                    "secondary_backfill_started": false,
                    "secondary_committed_seq": 50
                }
            ],
            "routes": [
                {"route_key": "hourwing-internal", "scope_id": 1}
            ]
        }
    })
}

#[test]
fn default_status_output_is_unchanged_in_human_and_json_modes() {
    let doc = realistic_healthy_dns_cluster_status();
    let srv = MockStatusServer::spawn("200 OK", doc.clone(), 2);

    let human = run_hourwing(&["status", "--url", &srv.url]);
    assert!(
        human.status.success(),
        "default status failed: stderr={}",
        String::from_utf8_lossy(&human.stderr)
    );
    let human_out = String::from_utf8_lossy(&human.stdout);
    assert!(human_out.contains("Hourwing Cluster: prod-west-01 (product)"));
    assert!(
        human_out.contains("Raft     : leader=node-2 term=5 catalog_version=31 cluster_version=1")
    );
    assert!(human_out
        .contains("Tablets  : 6 RF=2 tablets | active_primary_leases=6/6 | max_committed_seq=50"));
    assert!(!human_out.contains("Move Preflight"));
    assert!(!human_out.contains("unconditional_go"));

    let json_out = run_hourwing(&["status", "--url", &srv.url, "--json"]);
    assert!(json_out.status.success());
    assert_eq!(parse_stdout_json(&json_out), doc);

    let reqs = srv.finish();
    assert_eq!(reqs.len(), 2);
    for req in reqs {
        assert_eq!(req.method, "GET");
        assert_eq!(req.path, "/api/v1/status/cluster");
    }
}

#[test]
fn healthy_dns_cluster_live_get_passes_status_checks_with_mandatory_manual_confirmations() {
    let temp = tempfile::tempdir().expect("tempdir");
    let token_path = temp.path().join("admin.token");
    std::fs::write(&token_path, "secret-preflight-token-101\n").expect("write token");
    let token_str = token_path.to_str().expect("token path");

    let doc = realistic_healthy_dns_cluster_status();
    let srv = MockStatusServer::spawn("200 OK", doc, 2);

    // 1) JSON mode against non-leader voter node 1.
    let out_json = run_hourwing(&[
        "status",
        "--move-preflight-node",
        "1",
        "--url",
        &srv.url,
        "--bearer-token-file",
        token_str,
        "--json",
    ]);
    assert!(
        out_json.status.success(),
        "healthy DNS preflight failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out_json.stdout),
        String::from_utf8_lossy(&out_json.stderr)
    );
    let stdout_text = String::from_utf8_lossy(&out_json.stdout);
    let stderr_text = String::from_utf8_lossy(&out_json.stderr);
    assert!(!stdout_text.contains("secret-preflight-token-101"));
    assert!(!stderr_text.contains("secret-preflight-token-101"));

    let report = parse_stdout_json(&out_json);
    assert_eq!(report["read_only"], json!(true));
    assert_eq!(
        report["verdict"],
        json!("status_checks_passed_manual_confirm_required")
    );
    assert_eq!(report["status_checks_passed"], json!(true));
    assert_eq!(report["unconditional_go"], json!(false));
    assert_eq!(report["manual_confirmation_required"], json!(true));
    assert_eq!(report["counts"]["blocked"], json!(0));
    assert_eq!(report["counts"]["insufficient_evidence"], json!(0));
    assert_eq!(report["counts"]["passed"], json!(9));
    assert_eq!(
        report["observed"]["remaining_healthy_voters"],
        json!([2, 3])
    );
    assert_eq!(report["observed"]["required_quorum"], json!(2));
    assert_eq!(report["observed"]["target_is_raft_leader"], json!(false));

    let manual_ids: Vec<&str> = report["manual_confirmations"]
        .as_array()
        .expect("manual_confirmations array")
        .iter()
        .filter_map(|m| m["id"].as_str())
        .collect();
    for required in [
        "external_isolation_and_fencing",
        "auto_restart_disabled",
        "endpoint_drift_dns_and_peer_listen",
        "physical_host_and_failure_domain_separation",
        "founding_move_vs_voter_relocation_boundary",
    ] {
        assert!(
            manual_ids.contains(&required),
            "missing mandatory manual confirmation {required}: {manual_ids:?}"
        );
    }

    // 2) Human mode against current Raft leader voter node 2.
    let out_human = run_hourwing(&[
        "status",
        "--move-preflight-node=2",
        "--url",
        &srv.url,
        "--bearer-token-file",
        token_str,
    ]);
    assert!(out_human.status.success());
    let human_text = String::from_utf8_lossy(&out_human.stdout);
    assert!(human_text.contains("NOT UNCONDITIONAL GO"));
    assert!(human_text.contains("raft_leader=yes"));
    assert!(human_text.contains("external_isolation_and_fencing"));
    assert!(human_text.contains("auto_restart_disabled"));
    assert!(human_text.contains("endpoint_drift_dns_and_peer_listen"));

    let reqs = srv.finish();
    assert_eq!(reqs.len(), 2);
    for req in reqs {
        assert_eq!(req.method, "GET");
        assert_eq!(req.path, "/api/v1/status/cluster");
        assert_eq!(
            req.authorization.as_deref(),
            Some("Bearer secret-preflight-token-101")
        );
    }
}

#[test]
fn blocks_fixed_ip_loopback_and_colocated_endpoints_with_redaction() {
    let temp = tempfile::tempdir().expect("tempdir");

    // Case A: Fixed literal IPs on distinct hosts -> blocked by fixed_peer_address, not co-located.
    let mut fixed_doc = realistic_healthy_dns_cluster_status();
    fixed_doc["data"]["nodes"][0]["peer_addr"] = json!("10.40.0.11:9301");
    fixed_doc["data"]["nodes"][1]["peer_addr"] = json!("10.40.0.12:9301");
    fixed_doc["data"]["nodes"][2]["peer_addr"] = json!("10.40.0.13:9301");
    let fixed_path = write_status_file(temp.path(), "fixed.json", &fixed_doc);

    let fixed_out = run_hourwing(&[
        "status",
        "--move-preflight-node",
        "1",
        "--status-file",
        &fixed_path,
        "--json",
    ]);
    assert!(!fixed_out.status.success());
    let fixed_report = parse_stdout_json(&fixed_out);
    assert_eq!(fixed_report["verdict"], json!("blocked"));
    assert_eq!(
        check_status(&fixed_report, "peer_address_movability"),
        "blocked"
    );
    assert_eq!(check_status(&fixed_report, "endpoint_colocation"), "passed");

    // Case B: Co-located DNS hostnames for voters 1 & 2, with --redact over live GET.
    let mut coloc_doc = realistic_healthy_dns_cluster_status();
    coloc_doc["data"]["nodes"][0]["peer_addr"] = json!("shared-blade-01.corp.internal:9301");
    coloc_doc["data"]["nodes"][1]["peer_addr"] = json!("SHARED-BLADE-01.CORP.INTERNAL.:9302");
    coloc_doc["data"]["nodes"][2]["peer_addr"] = json!("other-blade-02.corp.internal:9301");
    let srv = MockStatusServer::spawn("200 OK", coloc_doc, 2);

    let coloc_json = run_hourwing(&[
        "status",
        "--move-preflight-node",
        "1",
        "--url",
        &srv.url,
        "--redact",
        "--json",
    ]);
    assert!(!coloc_json.status.success());
    let coloc_raw = String::from_utf8_lossy(&coloc_json.stdout);
    let coloc_report = parse_stdout_json(&coloc_json);
    assert_eq!(coloc_report["verdict"], json!("blocked"));
    assert_eq!(coloc_report["redacted"], json!(true));
    assert_eq!(coloc_report["source"], json!("<redacted>"));
    assert_eq!(coloc_report["cluster"], json!("<redacted-cluster>"));
    assert_eq!(
        check_status(&coloc_report, "endpoint_colocation"),
        "blocked"
    );

    let coloc_human = run_hourwing(&[
        "status",
        "--move-preflight-node",
        "1",
        "--url",
        &srv.url,
        "--redact",
    ]);
    assert!(!coloc_human.status.success());
    let coloc_human_str = String::from_utf8_lossy(&coloc_human.stdout);

    for secret in [
        "shared-blade-01",
        "SHARED-BLADE-01",
        "other-blade-02",
        "prod-west-01",
        &srv.url,
    ] {
        assert!(!coloc_raw.contains(secret), "JSON leaked {secret}");
        assert!(
            !coloc_human_str.contains(secret),
            "human output leaked {secret}"
        );
    }
    assert!(coloc_raw.contains("<redacted-host-1>"));
    let reqs = srv.finish();
    assert_eq!(reqs.len(), 2);

    // Case C: Loopback endpoints -> blocked on both movability and co-location.
    let mut loopback_doc = realistic_healthy_dns_cluster_status();
    loopback_doc["data"]["nodes"][0]["peer_addr"] = json!("127.0.0.1:9301");
    loopback_doc["data"]["nodes"][1]["peer_addr"] = json!("127.0.0.1:9302");
    loopback_doc["data"]["nodes"][2]["peer_addr"] = json!("127.0.0.1:9303");
    let loopback_path = write_status_file(temp.path(), "loopback.json", &loopback_doc);

    let loopback_out = run_hourwing(&[
        "status",
        "--move-preflight-node",
        "1",
        "--status-file",
        &loopback_path,
        "--json",
    ]);
    assert!(!loopback_out.status.success());
    let loopback_report = parse_stdout_json(&loopback_out);
    assert_eq!(
        check_status(&loopback_report, "peer_address_movability"),
        "blocked"
    );
    assert_eq!(
        check_status(&loopback_report, "endpoint_colocation"),
        "blocked"
    );
}

#[test]
fn blocks_joint_consensus_quorum_loss_member_ops_replica_lag_and_disk_hazards() {
    let temp = tempfile::tempdir().expect("tempdir");

    // 1) Joint consensus active.
    let mut joint = realistic_healthy_dns_cluster_status();
    joint["data"]["raft"]["applied_voter_configs"] = json!([[1, 2, 3], [2, 3, 4]]);
    joint["data"]["raft"]["members"] = json!([1, 2, 3, 4]);
    let p = write_status_file(temp.path(), "joint.json", &joint);
    let out = run_hourwing(&[
        "status",
        "--move-preflight-node",
        "1",
        "--status-file",
        &p,
        "--json",
    ]);
    assert!(!out.status.success());
    let r = parse_stdout_json(&out);
    assert_eq!(r["verdict"], json!("blocked"));
    assert_eq!(
        check_status(&r, "voter_membership_and_joint_consensus"),
        "blocked"
    );
    assert_eq!(
        check_status(&r, "quorum_after_single_voter_loss"),
        "blocked"
    );

    // 2) Another voter already down -> stopping target breaks 2/3 majority and RF=2 surviving peers.
    let mut quorum_loss = realistic_healthy_dns_cluster_status();
    quorum_loss["data"]["nodes"][2]["reachable"] = json!(false);
    quorum_loss["data"]["nodes"][2]["healthy"] = json!(false);
    let p = write_status_file(temp.path(), "quorum_loss.json", &quorum_loss);
    let out = run_hourwing(&[
        "status",
        "--move-preflight-node",
        "1",
        "--status-file",
        &p,
        "--json",
    ]);
    assert!(!out.status.success());
    let r = parse_stdout_json(&out);
    assert_eq!(r["verdict"], json!("blocked"));
    assert_eq!(
        check_status(&r, "quorum_after_single_voter_loss"),
        "blocked"
    );
    assert_eq!(check_status(&r, "surviving_storage_peers"), "blocked");

    // 3) Active membership / placement operations (expansion, pending_handoff, pending_removals, other drain).
    let mut ops = realistic_healthy_dns_cluster_status();
    ops["data"]["raft"]["expansion"] =
        json!({"node": 4, "primaries": [1], "secondaries": [2], "kind": "expansion"});
    ops["data"]["raft"]["pending_handoff"] = json!(true);
    ops["data"]["raft"]["pending_removals"] = json!([5]);
    ops["data"]["raft"]["draining_nodes"] = json!([2]);
    let p = write_status_file(temp.path(), "ops.json", &ops);
    let out = run_hourwing(&[
        "status",
        "--move-preflight-node",
        "1",
        "--status-file",
        &p,
        "--json",
    ]);
    assert!(!out.status.success());
    let r = parse_stdout_json(&out);
    assert_eq!(check_status(&r, "member_operations_idle"), "blocked");

    // 4) Replica not caught up / backfill running / stalled installation.
    let mut lag = realistic_healthy_dns_cluster_status();
    lag["data"]["tablets"][0]["secondary_caught_up"] = json!(false);
    lag["data"]["tablets"][0]["secondary_backfill_started"] = json!(true);
    lag["data"]["nodes"][1]["repair"]["stalled_installations"] = json!([{"tablet": 1, "epoch": 2, "role": "secondary", "failed_attempts": 3, "age_seconds": 15}]);
    let p = write_status_file(temp.path(), "lag.json", &lag);
    let out = run_hourwing(&[
        "status",
        "--move-preflight-node",
        "1",
        "--status-file",
        &p,
        "--json",
    ]);
    assert!(!out.status.success());
    let r = parse_stdout_json(&out);
    assert_eq!(check_status(&r, "replica_health_and_catchup"), "blocked");

    // 5) Slow disk and high/critical disk watermark on surviving peer.
    let mut disk = realistic_healthy_dns_cluster_status();
    disk["data"]["raft"]["slow_disk"]["suspect_nodes"] = json!([3]);
    disk["data"]["raft"]["disk_watermarks"]["critical_nodes"] = json!([2]);
    let p = write_status_file(temp.path(), "disk.json", &disk);
    let out = run_hourwing(&[
        "status",
        "--move-preflight-node",
        "1",
        "--status-file",
        &p,
        "--json",
    ]);
    assert!(!out.status.success());
    let r = parse_stdout_json(&out);
    assert_eq!(check_status(&r, "surviving_storage_peers"), "blocked");

    // 6) Standalone single-process / RF=1 cluster.
    let mut standalone = realistic_healthy_dns_cluster_status();
    standalone["data"]["mode"] = json!("standalone");
    standalone["data"]["replication_factor"] = json!(1);
    let p = write_status_file(temp.path(), "standalone.json", &standalone);
    let out = run_hourwing(&[
        "status",
        "--move-preflight-node",
        "1",
        "--status-file",
        &p,
        "--json",
    ]);
    assert!(!out.status.success());
    let r = parse_stdout_json(&out);
    assert_eq!(check_status(&r, "cluster_mode_and_rf"), "blocked");
}

#[test]
fn checks_actual_relocated_voter_set_and_distinguishes_drained_vs_mid_drain_target() {
    let temp = tempfile::tempdir().expect("tempdir");

    // Cluster after `relocate-voter --from 1 --to 4`: voters are [2, 3, 4], node 1 is a learner.
    let mut relocated = realistic_healthy_dns_cluster_status();
    relocated["data"]["raft"]["members"] = json!([2, 3, 4]);
    relocated["data"]["raft"]["applied_voter_configs"] = json!([[2, 3, 4]]);
    relocated["data"]["raft"]["learners"] = json!([1]);
    relocated["data"]["raft"]["storage_nodes"] = json!([1, 2, 3, 4]);
    relocated["data"]["raft"]["disk_watermarks"]["nodes"]["4"] = json!({
        "total_bytes": 1000000,
        "available_bytes": 800000,
        "used_percent": 20.0,
        "state": "ok"
    });
    relocated["data"]["nodes"].as_array_mut().unwrap().push(json!({
        "node_id": 4,
        "peer_addr": "hw-node-4.prod.internal:9301",
        "role": "all",
        "reachable": true,
        "healthy": true,
        "draining": false,
        "is_raft_leader": false,
        "poisoned": false,
        "disk": {"total_bytes": 1000000, "available_bytes": 800000, "used_percent": 20.0, "state": "ok"},
        "primary_tablets": 0,
        "secondary_tablets": 0,
        "maintenance": {"compactions": 1, "expired_parts": 0, "failed": false},
        "repair": {"stalled_installations": []}
    }));
    let p = write_status_file(temp.path(), "relocated.json", &relocated);

    // Node 1 is no longer an active voter -> blocked (do not conflate relocate-voter with host move).
    let out_n1 = run_hourwing(&[
        "status",
        "--move-preflight-node",
        "1",
        "--status-file",
        &p,
        "--json",
    ]);
    assert!(!out_n1.status.success());
    let r1 = parse_stdout_json(&out_n1);
    assert_eq!(
        check_status(&r1, "voter_membership_and_joint_consensus"),
        "blocked"
    );

    // Node 4 IS an active voter in [2, 3, 4] -> status checks pass (manual confirm still required).
    let out_n4 = run_hourwing(&[
        "status",
        "--move-preflight-node",
        "4",
        "--status-file",
        &p,
        "--json",
    ]);
    assert!(out_n4.status.success());
    let r4 = parse_stdout_json(&out_n4);
    assert_eq!(
        r4["verdict"],
        json!("status_checks_passed_manual_confirm_required")
    );
    assert_eq!(r4["observed"]["remaining_healthy_voters"], json!([2, 3]));
    assert_eq!(r4["unconditional_go"], json!(false));

    // Mid-drain target (draining=true, still holds tablets) -> blocked.
    let mut mid_drain = realistic_healthy_dns_cluster_status();
    mid_drain["data"]["raft"]["draining_nodes"] = json!([1]);
    mid_drain["data"]["nodes"][0]["draining"] = json!(true);
    let p_mid = write_status_file(temp.path(), "mid_drain.json", &mid_drain);
    let out_mid = run_hourwing(&[
        "status",
        "--move-preflight-node",
        "1",
        "--status-file",
        &p_mid,
        "--json",
    ]);
    assert!(!out_mid.status.success());
    let r_mid = parse_stdout_json(&out_mid);
    assert_eq!(check_status(&r_mid, "member_operations_idle"), "blocked");

    // Fully-drained target (draining=true, 0P/0S, all tablets on {2, 3}) -> member_operations_idle passes.
    let mut drained = realistic_healthy_dns_cluster_status();
    drained["data"]["raft"]["draining_nodes"] = json!([1]);
    drained["data"]["nodes"][0]["draining"] = json!(true);
    drained["data"]["nodes"][0]["primary_tablets"] = json!(0);
    drained["data"]["nodes"][0]["secondary_tablets"] = json!(0);
    drained["data"]["tablets"] = json!([
        {
            "scope_group": 0,
            "tablet_id": 1,
            "primary_node": 2,
            "primary_healthy": true,
            "primary_caught_up": true,
            "primary_lease_valid": true,
            "primary_committed_seq": 50,
            "secondary_node": 3,
            "secondary_healthy": true,
            "secondary_caught_up": true,
            "secondary_backfill_started": false,
            "secondary_committed_seq": 50
        },
        {
            "scope_group": 0,
            "tablet_id": 2,
            "primary_node": 3,
            "primary_healthy": true,
            "primary_caught_up": true,
            "primary_lease_valid": true,
            "primary_committed_seq": 50,
            "secondary_node": 2,
            "secondary_healthy": true,
            "secondary_caught_up": true,
            "secondary_backfill_started": false,
            "secondary_committed_seq": 50
        }
    ]);
    let p_drained = write_status_file(temp.path(), "drained.json", &drained);
    let out_drained = run_hourwing(&[
        "status",
        "--move-preflight-node",
        "1",
        "--status-file",
        &p_drained,
        "--json",
    ]);
    assert!(out_drained.status.success());
    let r_drained = parse_stdout_json(&out_drained);
    assert_eq!(check_status(&r_drained, "member_operations_idle"), "passed");
    assert_eq!(
        r_drained["verdict"],
        json!("status_checks_passed_manual_confirm_required")
    );
}

#[test]
fn insufficient_evidence_fails_closed_offline_without_network() {
    let temp = tempfile::tempdir().expect("tempdir");

    // Partial legacy status JSON missing applied_voter_configs, pending_handoff, pending_removals,
    // slow_disk, disk_watermarks, and tablets — zero hard blockers, but multiple missing proofs.
    let mut partial = realistic_healthy_dns_cluster_status();
    let raft_obj = partial["data"]["raft"].as_object_mut().unwrap();
    raft_obj.insert("applied_voter_configs".to_owned(), Value::Null);
    raft_obj.insert("membership_log_id".to_owned(), Value::Null);
    raft_obj.insert("pending_handoff".to_owned(), Value::Null);
    raft_obj.insert("pending_removals".to_owned(), Value::Null);
    raft_obj.insert("slow_disk".to_owned(), Value::Null);
    raft_obj.insert("disk_watermarks".to_owned(), Value::Null);
    partial["data"]["tablets"] = json!([]);

    let path = write_status_file(temp.path(), "partial-secret-dir.json", &partial);
    let out = run_hourwing(&[
        "status",
        "--move-preflight-node",
        "1",
        "--status-file",
        &path,
        "--redact",
        "--json",
    ]);
    assert!(!out.status.success());
    let raw = String::from_utf8_lossy(&out.stdout);
    assert!(!raw.contains("partial-secret-dir.json"));
    let report = parse_stdout_json(&out);
    assert_eq!(report["verdict"], json!("insufficient_evidence"));
    assert_eq!(report["counts"]["blocked"], json!(0));
    assert!(report["counts"]["insufficient_evidence"].as_u64().unwrap() >= 4);
    assert_eq!(report["unconditional_go"], json!(false));
    assert_eq!(
        check_status(&report, "voter_membership_and_joint_consensus"),
        "insufficient_evidence"
    );
    assert_eq!(
        check_status(&report, "quorum_after_single_voter_loss"),
        "insufficient_evidence"
    );
    assert_eq!(
        check_status(&report, "member_operations_idle"),
        "insufficient_evidence"
    );
    assert_eq!(
        check_status(&report, "replica_health_and_catchup"),
        "insufficient_evidence"
    );
    assert_eq!(
        check_status(&report, "surviving_storage_peers"),
        "insufficient_evidence"
    );
}

#[test]
fn cli_flag_validation_and_help_text() {
    let help = run_hourwing(&["status", "--help"]);
    assert!(help.status.success());
    let help_err = String::from_utf8_lossy(&help.stderr);
    assert!(help_err.contains("--move-preflight-node"));
    assert!(help_err.contains("--status-file"));
    assert!(help_err.contains("--redact"));

    for bad_args in [
        &["status", "--move-preflight-node", "0"][..],
        &["status", "--move-preflight-node", "abc"][..],
        &["status", "--status-file", "/tmp/nonexistent.json"][..],
        &["status", "--redact"][..],
        &[
            "status",
            "--move-preflight-node",
            "1",
            "--status-file",
            "/tmp/nonexistent.json",
            "--url",
            "http://127.0.0.1:9201",
        ][..],
    ] {
        let out = run_hourwing(bad_args);
        assert!(
            !out.status.success(),
            "expected failure for args {bad_args:?}, got stdout={:?}",
            String::from_utf8_lossy(&out.stdout)
        );
    }
}
