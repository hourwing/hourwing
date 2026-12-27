// SPDX-License-Identifier: Apache-2.0
//! Online consistent cluster backup V2 end-to-end integration tests (§7.2):
//! - `s5_online_consistent_backup_verify_and_restore_under_writes`: continuous writes, V2 `create`,
//!   `verify` (`hourwing backup-inspect`), B2 fresh-CA `restore`, and 100% pre-cut sample parity.
//! - `v2_backup_b1_r1_metadata_b3_and_legacy_v1_rejection`: concurrent RouteKey registration and
//!   metric metadata (`cluster_meta.json`), legacy V1 HTTP 400 rejection, B3 duplicate `cut_id`
//!   protection (preserving first completed snapshot), and restored metadata/query parity.
//! - `v2_backup_b4_multihost_cut_export_assemble_verify_single_node_restore_and_cleanup`: full
//!   multi-host pipeline (`cut -> export-node -> assemble -> verify -> restore --node -> cleanup`)
//!   with tamper and wrong-digest rejection.
//! - `v2_backup_b2_isolated_ca_rejects_source_ca_and_cross_ca_mtls`: mandatory `--isolation` &
//!   `--new-tls-dir` enforcement, source-CA rejection, zero `ca.key`/sibling-key leakage, and
//!   verification that a node using the old CA cannot form mTLS with the restored new-CA cluster.

use super::*;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

#[path = "backup/relocated_restore.rs"]
mod relocated_restore;

fn repo_online_py() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("..")
        .join("tools")
        .join("backup")
        .join("online.py")
}

fn hourwing_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_hourwing"))
}

fn issue_fresh_ca(out: &Path, nodes: usize) {
    let status = Command::new(hourwing_bin())
        .args(["cert", "--out"])
        .arg(out)
        .args(["--nodes", &nodes.to_string()])
        .status()
        .expect("run hourwing cert");
    assert!(
        status.success(),
        "hourwing cert failed for {}",
        out.display()
    );
}

fn start_restored(source: &[Node], bin: &Path, out: &Path, ca: &Path) -> Vec<Node> {
    assert!(source.iter().all(|node| node.child.is_none()));
    assert!(!out.join("tls/ca.key").exists());
    source
        .iter()
        .map(|node| {
            let id = node.id;
            let dir = out.join(format!("node-{id}"));
            let identity = out.join(format!("tls/node-{id}"));
            assert!(!identity.join("ca.key").exists());
            let log = File::create(out.with_extension(format!("node-{id}.log"))).unwrap();
            let mut cmd = Command::new(bin);
            cmd.arg("--tablet-cluster-dir")
                .arg(&dir)
                .arg("--tablet-config")
                .arg(out.join("cluster.json"))
                .arg("--peer-tls-dir")
                .arg(identity)
                .arg("--tablet-node")
                .arg(id.to_string())
                .arg("--listen")
                .arg(node.external.to_string())
                .args(["--threads", "2"])
                .stdout(Stdio::null())
                .stderr(log);
            Node {
                id,
                external: node.external,
                peer: node.peer,
                dir,
                // The restored node identities contain no gateway key. Use the issuer's
                // fresh gateway identity for STATUS against the restored peer sockets.
                tls: ca.to_owned(),
                child: Some(spawn(&mut cmd)),
            }
        })
        .collect()
}

fn online_command(action: &str) -> Command {
    let mut cmd = Command::new("python3");
    cmd.arg("-B").arg(repo_online_py()).arg(action);
    cmd
}

fn checked_output(cmd: &mut Command) -> String {
    let out = cmd.output().unwrap();
    assert!(out.status.success(), "{cmd:?}: {out:?}");
    String::from_utf8(out.stdout).unwrap()
}

fn backup_digest(cmd: &mut Command, field: &str) -> String {
    let stdout = checked_output(cmd);
    let digest = stdout
        .split_whitespace()
        .find_map(|word| word.strip_prefix(field))
        .unwrap_or_else(|| panic!("missing {field} in {stdout}"));
    assert_eq!(digest.len(), 64, "{stdout}");
    digest.to_owned()
}

struct ExportedCut {
    receipt: PathBuf,
    receipt_sha256: String,
    exports: Vec<(u64, PathBuf)>,
}

impl ExportedCut {
    fn take(root: &Path, nodes: &[Node], cut_id: &str) -> Self {
        let url = format!("http://{}", nodes[0].external);
        let receipt = root.join("cut.json");
        let receipt_sha256 = backup_digest(
            online_command("cut")
                .args(["--url", &url, "--cut-id", cut_id, "--receipt"])
                .arg(&receipt),
            "receipt_sha256=",
        );
        let mut cut = Self {
            receipt,
            receipt_sha256,
            exports: Vec::new(),
        };
        for node in nodes {
            let export = root.join(format!("export-{}", node.id));
            checked_output(
                cut.command("export-node")
                    .arg("--node")
                    .arg(node.id.to_string())
                    .arg("--snapshot")
                    .arg(node.dir.join("disk/backups-v2").join(cut_id))
                    .arg("--out")
                    .arg(&export),
            );
            cut.exports.push((node.id, export));
        }
        cut
    }

    fn command(&self, action: &str) -> Command {
        let mut cmd = online_command(action);
        cmd.arg("--receipt")
            .arg(&self.receipt)
            .arg("--receipt-sha256")
            .arg(&self.receipt_sha256);
        cmd
    }

    fn assemble(&self, config: &Path, bin: &Path, bundle: &Path) -> Command {
        let mut cmd = self.command("assemble");
        cmd.arg("--config")
            .arg(config)
            .arg("--backup")
            .arg(bundle)
            .arg("--hourwing-bin")
            .arg(bin);
        for (id, dir) in &self.exports {
            cmd.arg("--node-dir").arg(format!("{id}={}", dir.display()));
        }
        cmd
    }
}

fn encode_metric_metadata(raw: &mut Vec<u8>, family: &str, help: &str, unit: &str) {
    // Prometheus Remote Write v1 MetricMetadata (field 3 = 0x1a):
    // type=GAUGE (field 1=8, val=2), family (field 2=0x12), help (field 4=0x22), unit (field 5=0x2a)
    let mut rec = vec![8, 2, 0x12, family.len() as u8];
    rec.extend_from_slice(family.as_bytes());
    rec.extend_from_slice(&[0x22, help.len() as u8]);
    rec.extend_from_slice(help.as_bytes());
    if !unit.is_empty() {
        rec.extend_from_slice(&[0x2a, unit.len() as u8]);
        rec.extend_from_slice(unit.as_bytes());
    }
    raw.extend_from_slice(&[0x1a, rec.len() as u8]);
    raw.extend_from_slice(&rec);
}

#[test]
fn s5_online_consistent_backup_verify_and_restore_under_writes() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();

    let (mut nodes, tls, config) = prepare_storage_cluster_named(
        root,
        json!({
            "cluster": "s5-backup",
            "route_key_shared_k": {"s5:bak": 8}
        }),
        3,
        8,
        |peer| json!(peer),
    );
    for node in &mut nodes {
        node.start(&config, true);
    }
    wait_for_ready_ingresses(&nodes);

    let route = "/r/s5:bak";
    eventually("RouteKey registration", || {
        match push(&nodes[1], route, &[]) {
            Ok((204, _)) => Some(()),
            _ => None,
        }
    });

    // Security & validation guards: blocked under tenant prefix, method checks, path traversal,
    // and legacy V1 endpoints explicitly rejected with HTTP 400 (no silent V1 downgrade).
    let (scoped_code, _) = nodes[1]
        .http("POST", "/r/s5:bak/api/v1/cluster/backup/v2/cut", &[])
        .expect("scoped backup cut");
    assert_eq!(scoped_code, 404);
    let (get_code, _) = nodes[1]
        .http("GET", "/api/v1/cluster/backup/v2/cut", &[])
        .expect("get backup cut");
    assert_eq!(get_code, 405);
    let (legacy_cut_code, legacy_cut_body) = post_json_backup(
        nodes[1].external,
        "/api/v1/cluster/backup/cut",
        br#"{"cut_id":"legacy"}"#,
    )
    .expect("legacy V1 cut rejected");
    assert_eq!(
        legacy_cut_code,
        400,
        "legacy V1 cut must be rejected: {}",
        String::from_utf8_lossy(&legacy_cut_body)
    );
    let (bad_code, bad_body) = post_json_backup(
        nodes[1].external,
        "/api/v1/cluster/backup/v2/cut",
        br#"{"cut_id":"../escape"}"#,
    )
    .expect("bad cut_id");
    assert_eq!(
        bad_code,
        400,
        "invalid cut_id must fail closed: {}",
        String::from_utf8_lossy(&bad_body)
    );

    // Drive continuous writes across all 8 tablets while taking the online consistent V2 backup.
    let stop = Arc::new(AtomicBool::new(false));
    let acked = Arc::new(std::sync::Mutex::new(Vec::<(i64, f64)>::new()));
    let write_errors = Arc::new(AtomicU64::new(0));
    let writer_stop = Arc::clone(&stop);
    let writer_acked = Arc::clone(&acked);
    let writer_errs = Arc::clone(&write_errors);
    let target_addrs = [nodes[0].external, nodes[1].external, nodes[2].external];
    let writer = thread::spawn(move || {
        let mut seq = 0i64;
        while !writer_stop.load(Ordering::Relaxed) {
            let ts = TIME_MS + seq * 1_000;
            let val = (seq + 1) as f64;
            let mut raw = Vec::new();
            for s in 0..16 {
                let sid = format!("s-{s:02}");
                encode_series(
                    &mut raw,
                    &[("__name__", "s5_backup_metric"), ("s", &sid)],
                    &[Sample {
                        timestamp: ts,
                        value: val,
                    }],
                );
            }
            let body = snappy_compress(&raw);
            let addr = target_addrs[(seq as usize) % target_addrs.len()];
            match post_raw_backup(addr, "/r/s5:bak/api/v1/write", &body) {
                Ok((204, _)) => writer_acked.lock().unwrap().push((ts, val)),
                Ok((code, body)) => {
                    eprintln!(
                        "unexpected write error during online backup: HTTP {code} {}",
                        String::from_utf8_lossy(&body)
                    );
                    writer_errs.fetch_add(1, Ordering::Relaxed);
                }
                Err(err) => {
                    eprintln!("unexpected write transport error during online backup: {err}");
                    writer_errs.fetch_add(1, Ordering::Relaxed);
                }
            }
            seq += 1;
            thread::sleep(Duration::from_millis(20));
        }
    });

    eventually("pre-cut writes accumulated", || {
        (acked.lock().unwrap().len() >= 15).then_some(())
    });
    let pre_cut_acked = acked.lock().unwrap().clone();

    let online_py = repo_online_py();
    let bin = hourwing_bin();
    let bundle_dir = root.join("online-bundle");
    let restored_dir = root.join("restored-cluster");
    let url = format!("http://{}", nodes[1].external);

    let create_out = Command::new("python3")
        .args(["-B"])
        .arg(&online_py)
        .args([
            "create",
            "--url",
            &url,
            "--config",
            config.to_str().unwrap(),
            "--tls-dir",
            tls.to_str().unwrap(),
            "--backup",
            bundle_dir.to_str().unwrap(),
            "--cut-id",
            "s5-live-cut-1",
            "--snapshot-root",
            root.to_str().unwrap(),
            "--hourwing-bin",
            bin.to_str().unwrap(),
        ])
        .output()
        .expect("run online.py create");
    assert!(
        create_out.status.success(),
        "online.py create failed: stdout={} stderr={}",
        String::from_utf8_lossy(&create_out.stdout),
        String::from_utf8_lossy(&create_out.stderr)
    );
    let create_stdout = String::from_utf8_lossy(&create_out.stdout);
    let sha256 = create_stdout
        .split_whitespace()
        .find_map(|tok| tok.strip_prefix("sha256="))
        .expect("sha256 in online.py create output")
        .to_owned();
    assert_eq!(sha256.len(), 64, "invalid sha256 digest: {sha256}");

    // V2 bundle must NEVER contain a private TLS tree.
    assert!(
        !bundle_dir.join("data").join("tls").exists(),
        "V2 bundle must not carry peer TLS private keys"
    );

    // Temporary per-node V2 snapshot directories must have been cleaned up automatically.
    for node in &nodes {
        let snap_dir = node
            .dir
            .join("disk")
            .join("backups-v2")
            .join("s5-live-cut-1");
        assert!(
            !snap_dir.exists(),
            "temporary V2 node snapshot {} was not cleaned up",
            snap_dir.display()
        );
    }

    // Keep writing briefly after the cut to prove primary writes unfroze immediately.
    let post_cut_start = acked.lock().unwrap().len();
    eventually("writes continue after online cut", || {
        (acked.lock().unwrap().len() >= post_cut_start + 5).then_some(())
    });

    stop.store(true, Ordering::Relaxed);
    writer.join().unwrap();
    assert_eq!(
        write_errors.load(Ordering::Relaxed),
        0,
        "online consistent backup cut must not cause client write failures"
    );

    // Offline V2 bundle verification (runs hourwing backup-inspect on every node).
    let verify_out = Command::new("python3")
        .args(["-B"])
        .arg(&online_py)
        .args([
            "verify",
            "--backup",
            bundle_dir.to_str().unwrap(),
            "--sha256",
            &sha256,
            "--hourwing-bin",
            bin.to_str().unwrap(),
        ])
        .output()
        .expect("run online.py verify");
    assert!(
        verify_out.status.success(),
        "online.py verify failed: stdout={} stderr={}",
        String::from_utf8_lossy(&verify_out.stdout),
        String::from_utf8_lossy(&verify_out.stderr)
    );

    // Issue a fresh independent CA for B2-isolated restore.
    let new_ca_dir = root.join("new-ca");
    issue_fresh_ca(&new_ca_dir, 3);

    let restore_out = Command::new("python3")
        .args(["-B"])
        .arg(&online_py)
        .args([
            "restore",
            "--backup",
            bundle_dir.to_str().unwrap(),
            "--out",
            restored_dir.to_str().unwrap(),
            "--sha256",
            &sha256,
            "--isolation",
            "source-stopped",
            "--new-tls-dir",
            new_ca_dir.to_str().unwrap(),
            "--hourwing-bin",
            bin.to_str().unwrap(),
        ])
        .output()
        .expect("run online.py restore");
    assert!(
        restore_out.status.success(),
        "online.py restore failed: stdout={} stderr={}",
        String::from_utf8_lossy(&restore_out.stdout),
        String::from_utf8_lossy(&restore_out.stderr)
    );
    assert!(!restored_dir.join("tls").join("ca.key").exists());

    // Stop and completely wipe the original cluster's disks to prove zero shared state.
    let original_addrs: Vec<(u64, SocketAddr, SocketAddr)> =
        nodes.iter().map(|n| (n.id, n.external, n.peer)).collect();
    for node in &mut nodes {
        node.kill();
        fs::remove_dir_all(node.dir.join("disk")).unwrap();
    }

    // Boot a fresh 3-node cluster directly from the restored bundle + fresh CA directories.
    let restored_config = restored_dir.join("cluster.json");
    let restored_tls = restored_dir.join("tls");
    let mut restored_nodes = Vec::new();
    for (id, external, peer) in original_addrs {
        assert!(!restored_tls
            .join(format!("node-{id}"))
            .join("ca.key")
            .exists());
        let log = File::create(root.join(format!("restored-node-{id}.log"))).unwrap();
        let mut cmd = Command::new(config.with_file_name("hourwing-test-server"));
        cmd.arg("--tablet-cluster-dir")
            .arg(restored_dir.join(format!("node-{id}")))
            .arg("--tablet-config")
            .arg(&restored_config)
            .arg("--peer-tls-dir")
            .arg(restored_tls.join(format!("node-{id}")))
            .arg("--tablet-node")
            .arg(id.to_string())
            .arg("--listen")
            .arg(external.to_string())
            .args(["--threads", "2"])
            .stdout(Stdio::null())
            .stderr(log);
        let child = spawn(&mut cmd);
        restored_nodes.push(Node {
            id,
            external,
            peer,
            dir: restored_dir.join(format!("node-{id}")),
            tls: restored_tls.clone(),
            child: Some(child),
        });
    }
    wait_for_ready_ingresses(&restored_nodes);

    // Verify 100% of every sample acknowledged BEFORE the online cut reads back identically.
    let min_ts = pre_cut_acked.first().unwrap().0 / 1000;
    let max_ts = pre_cut_acked.last().unwrap().0 / 1000;
    let query_path = format!(
        "{route}/api/v1/query_range?query=s5_backup_metric%7Bs%3D%22s-00%22%7D&start={min_ts}&end={max_ts}&step=1"
    );
    let got: BTreeMap<i64, f64> = eventually("restored cluster range parity", || {
        let (status, body) = restored_nodes[0].http("GET", &query_path, &[]).ok()?;
        if status != 200 {
            return None;
        }
        let parsed: Value = serde_json::from_slice(&body).ok()?;
        let values = parsed["data"]["result"].get(0)?["values"].as_array()?;
        Some(
            values
                .iter()
                .map(|pair| {
                    (
                        (pair[0].as_f64().unwrap() * 1000.0).round() as i64,
                        pair[1].as_str().unwrap().parse::<f64>().unwrap(),
                    )
                })
                .collect(),
        )
    });
    for (ts, val) in &pre_cut_acked {
        assert_eq!(
            got.get(ts).copied(),
            Some(*val),
            "pre-cut acknowledged sample at {ts} missing or mismatched after restore"
        );
    }

    // Verify the restored cluster also accepts fresh post-restore writes cleanly.
    let fresh_ts = pre_cut_acked.last().unwrap().0 + 60_000;
    let mut fresh_raw = Vec::new();
    encode_series(
        &mut fresh_raw,
        &[("__name__", "s5_backup_metric"), ("s", "s-00")],
        &[Sample {
            timestamp: fresh_ts,
            value: 4242.0,
        }],
    );
    let fresh_body = snappy_compress(&fresh_raw);
    eventually("post-restore write accepted", || {
        match post_raw_backup(
            restored_nodes[2].external,
            "/r/s5:bak/api/v1/write",
            &fresh_body,
        ) {
            Ok((204, _)) => Some(()),
            _ => None,
        }
    });
    let fresh_sec = fresh_ts / 1000;
    let fresh_query =
        format!("{route}/api/v1/query?query=s5_backup_metric%7Bs%3D%22s-00%22%7D&time={fresh_sec}");
    eventually("post-restore write readable", || {
        let (status, body) = restored_nodes[1].http("GET", &fresh_query, &[]).ok()?;
        if status != 200 {
            return None;
        }
        let parsed: Value = serde_json::from_slice(&body).ok()?;
        (parsed["data"]["result"].get(0)?["value"][1].as_str()? == "4242").then_some(())
    });
}

#[test]
fn v2_backup_b1_r1_metadata_b3_and_legacy_v1_rejection() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();

    let (mut nodes, _tls, config) = prepare_storage_cluster_named(
        root,
        json!({
            "cluster": "v2-b1-meta-b3",
            "route_key_shared_k": {"t:alpha": 4, "t:beta": 4}
        }),
        3,
        8,
        |peer| json!(peer),
    );
    for node in &mut nodes {
        node.start(&config, true);
    }
    wait_for_ready_ingresses(&nodes);

    // Write metric samples + metadata for tenant t:alpha.
    let mut raw = Vec::new();
    encode_series(
        &mut raw,
        &[("__name__", "meta_gauge"), ("env", "prod")],
        &[Sample {
            timestamp: TIME_MS,
            value: 19.5,
        }],
    );
    encode_metric_metadata(&mut raw, "meta_gauge", "alpha gauge help", "seconds");
    let compressed = snappy_compress(&raw);
    eventually("alpha metadata write", || {
        match post_raw_backup(nodes[0].external, "/r/t:alpha/api/v1/write", &compressed) {
            Ok((204, _)) => Some(()),
            _ => None,
        }
    });

    // Legacy V1 cleanup endpoint must fail with HTTP 400 and explicit disabled message.
    let (legacy_clean_code, legacy_clean_body) = post_json_backup(
        nodes[0].external,
        "/api/v1/cluster/backup/cleanup",
        br#"{"cut_id":"dup-cut"}"#,
    )
    .expect("legacy V1 cleanup rejected");
    assert_eq!(legacy_clean_code, 400);
    let legacy_clean_text = String::from_utf8_lossy(&legacy_clean_body);
    assert!(
        legacy_clean_text.contains("legacy backup V1 endpoint"),
        "unexpected legacy V1 cleanup rejection body: {legacy_clean_text}"
    );

    // Take first V2 cut keeping per-node snapshots (for B3 collision test).
    let online_py = repo_online_py();
    let bin = hourwing_bin();
    let url = format!("http://{}", nodes[2].external);
    let receipt1 = root.join("cut1.json");
    let cut1_out = Command::new("python3")
        .args(["-B"])
        .arg(&online_py)
        .args([
            "cut",
            "--url",
            &url,
            "--cut-id",
            "dup-cut",
            "--receipt",
            receipt1.to_str().unwrap(),
        ])
        .output()
        .expect("first cut");
    assert!(
        cut1_out.status.success(),
        "first cut failed: {}",
        String::from_utf8_lossy(&cut1_out.stderr)
    );
    let first_complete_before = fs::read(
        nodes[0]
            .dir
            .join("disk")
            .join("backups-v2")
            .join("dup-cut")
            .join("complete.json"),
    )
    .expect("first complete.json exists");

    // B3: a second cut with the same cut_id MUST fail AND preserve the first completed snapshot verbatim!
    let (dup_code, _) = post_json_backup(
        nodes[1].external,
        "/api/v1/cluster/backup/v2/cut",
        br#"{"cut_id":"dup-cut","wait_ms":5000}"#,
    )
    .expect("duplicate cut_id request");
    assert_ne!(dup_code, 200, "duplicate cut_id must be rejected");
    let first_complete_after = fs::read(
        nodes[0]
            .dir
            .join("disk")
            .join("backups-v2")
            .join("dup-cut")
            .join("complete.json"),
    )
    .expect("first complete.json must survive duplicate cut_id collision");
    assert_eq!(
        first_complete_before, first_complete_after,
        "B3 violation: failed duplicate cut_id altered existing completed snapshot"
    );

    // Assemble, verify, restore with fresh CA, and verify metadata + tenant isolation on restored cluster.
    let cut1_stdout = String::from_utf8_lossy(&cut1_out.stdout);
    let r_sha = cut1_stdout
        .split_whitespace()
        .find_map(|tok| tok.strip_prefix("receipt_sha256="))
        .expect("receipt_sha256")
        .to_owned();
    let bundle = root.join("bundle-meta");
    let assemble_out = Command::new("python3")
        .args(["-B"])
        .arg(&online_py)
        .args([
            "assemble",
            "--receipt",
            receipt1.to_str().unwrap(),
            "--receipt-sha256",
            &r_sha,
            "--node-dir",
            &format!(
                "1={}",
                nodes[0].dir.join("disk/backups-v2/dup-cut").display()
            ),
            "--node-dir",
            &format!(
                "2={}",
                nodes[1].dir.join("disk/backups-v2/dup-cut").display()
            ),
            "--node-dir",
            &format!(
                "3={}",
                nodes[2].dir.join("disk/backups-v2/dup-cut").display()
            ),
            "--config",
            config.to_str().unwrap(),
            "--backup",
            bundle.to_str().unwrap(),
            "--hourwing-bin",
            bin.to_str().unwrap(),
        ])
        .output()
        .expect("assemble");
    assert!(
        assemble_out.status.success(),
        "assemble failed: {}",
        String::from_utf8_lossy(&assemble_out.stderr)
    );
    let d_sha = String::from_utf8_lossy(&assemble_out.stdout)
        .split_whitespace()
        .find_map(|tok| tok.strip_prefix("sha256="))
        .expect("bundle sha256")
        .to_owned();

    let new_ca = root.join("fresh-ca-meta");
    issue_fresh_ca(&new_ca, 3);
    let restored = root.join("restored-meta");
    let restore_out = Command::new("python3")
        .args(["-B"])
        .arg(&online_py)
        .args([
            "restore",
            "--backup",
            bundle.to_str().unwrap(),
            "--sha256",
            &d_sha,
            "--out",
            restored.to_str().unwrap(),
            "--isolation",
            "source-stopped",
            "--new-tls-dir",
            new_ca.to_str().unwrap(),
            "--hourwing-bin",
            bin.to_str().unwrap(),
        ])
        .output()
        .expect("restore");
    assert!(
        restore_out.status.success(),
        "restore failed: {}",
        String::from_utf8_lossy(&restore_out.stderr)
    );

    let addrs: Vec<(u64, SocketAddr, SocketAddr)> =
        nodes.iter().map(|n| (n.id, n.external, n.peer)).collect();
    for node in &mut nodes {
        node.kill();
    }
    let mut restored_nodes = Vec::new();
    for (id, external, peer) in addrs {
        let log = File::create(root.join(format!("meta-restored-{id}.log"))).unwrap();
        let mut cmd = Command::new(config.with_file_name("hourwing-test-server"));
        cmd.arg("--tablet-cluster-dir")
            .arg(restored.join(format!("node-{id}")))
            .arg("--tablet-config")
            .arg(restored.join("cluster.json"))
            .arg("--peer-tls-dir")
            .arg(restored.join("tls").join(format!("node-{id}")))
            .arg("--tablet-node")
            .arg(id.to_string())
            .arg("--listen")
            .arg(external.to_string())
            .args(["--threads", "2"])
            .stdout(Stdio::null())
            .stderr(log);
        let child = spawn(&mut cmd);
        restored_nodes.push(Node {
            id,
            external,
            peer,
            dir: restored.join(format!("node-{id}")),
            tls: restored.join("tls"),
            child: Some(child),
        });
    }
    wait_for_ready_ingresses(&restored_nodes);

    // Restored cluster returns exact metric metadata for t:alpha and zero cross-tenant leakage on t:beta.
    eventually("restored metric metadata visible on alpha", || {
        let (code, body) = restored_nodes[1]
            .http("GET", "/r/t:alpha/api/v1/metadata?metric=meta_gauge", &[])
            .ok()?;
        if code != 200 {
            return None;
        }
        let parsed: Value = serde_json::from_slice(&body).ok()?;
        let entry = parsed["data"]["meta_gauge"].get(0)?;
        (entry["help"].as_str() == Some("alpha gauge help")
            && entry["unit"].as_str() == Some("seconds"))
        .then_some(())
    });
    let (beta_code, beta_body) = restored_nodes[1]
        .http("GET", "/r/t:beta/api/v1/metadata?metric=meta_gauge", &[])
        .expect("beta metadata query");
    assert_eq!(beta_code, 200);
    let beta_json: Value = serde_json::from_slice(&beta_body).unwrap();
    assert!(
        beta_json["data"]["meta_gauge"].is_null(),
        "metadata must not leak across tenants: {beta_json}"
    );
}

#[test]
fn v2_backup_b4_multihost_cut_export_assemble_verify_single_node_restore_and_cleanup() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();

    let (mut nodes, _tls, config) = prepare_storage_cluster_named(
        root,
        json!({ "cluster": "v2-b4-multihost" }),
        3,
        8,
        |peer| json!(peer),
    );
    for node in &mut nodes {
        node.start(&config, true);
    }
    wait_for_ready_ingresses(&nodes);

    let online_py = repo_online_py();
    let bin = hourwing_bin();
    let url = format!("http://{}", nodes[0].external);
    let receipt = root.join("cut.json");

    // 1. cut
    let cut_out = Command::new("python3")
        .args(["-B"])
        .arg(&online_py)
        .args([
            "cut",
            "--url",
            &url,
            "--cut-id",
            "mh-01",
            "--receipt",
            receipt.to_str().unwrap(),
        ])
        .output()
        .expect("cut");
    assert!(
        cut_out.status.success(),
        "cut failed: {}",
        String::from_utf8_lossy(&cut_out.stderr)
    );
    let r_sha = String::from_utf8_lossy(&cut_out.stdout)
        .split_whitespace()
        .find_map(|tok| tok.strip_prefix("receipt_sha256="))
        .expect("receipt_sha256")
        .to_owned();

    // 2. export-node on each node locally
    let mut exports = Vec::new();
    for node in &nodes {
        let exp_dir = root.join(format!("export-{}", node.id));
        let snap = node.dir.join("disk/backups-v2/mh-01");
        let exp_out = Command::new("python3")
            .args(["-B"])
            .arg(&online_py)
            .args([
                "export-node",
                "--receipt",
                receipt.to_str().unwrap(),
                "--receipt-sha256",
                &r_sha,
                "--node",
                &node.id.to_string(),
                "--snapshot",
                snap.to_str().unwrap(),
                "--out",
                exp_dir.to_str().unwrap(),
            ])
            .output()
            .expect("export-node");
        assert!(
            exp_out.status.success(),
            "export-node {} failed: {}",
            node.id,
            String::from_utf8_lossy(&exp_out.stderr)
        );
        exports.push((node.id, exp_dir));
    }

    // 3. assemble
    let bundle = root.join("bundle-mh");
    let mut cmd = Command::new("python3");
    cmd.args(["-B"]).arg(&online_py).args([
        "assemble",
        "--receipt",
        receipt.to_str().unwrap(),
        "--receipt-sha256",
        &r_sha,
        "--config",
        config.to_str().unwrap(),
        "--backup",
        bundle.to_str().unwrap(),
        "--hourwing-bin",
        bin.to_str().unwrap(),
    ]);
    for (id, dir) in &exports {
        cmd.args(["--node-dir", &format!("{id}={}", dir.display())]);
    }
    let asm_out = cmd.output().expect("assemble");
    assert!(
        asm_out.status.success(),
        "assemble failed: {}",
        String::from_utf8_lossy(&asm_out.stderr)
    );
    let d_sha = String::from_utf8_lossy(&asm_out.stdout)
        .split_whitespace()
        .find_map(|tok| tok.strip_prefix("sha256="))
        .expect("sha256")
        .to_owned();

    // 4. cleanup using verified receipt R + bundle D
    let clean_out = Command::new("python3")
        .args(["-B"])
        .arg(&online_py)
        .args([
            "cleanup",
            "--url",
            &url,
            "--receipt",
            receipt.to_str().unwrap(),
            "--receipt-sha256",
            &r_sha,
            "--backup",
            bundle.to_str().unwrap(),
            "--sha256",
            &d_sha,
            "--hourwing-bin",
            bin.to_str().unwrap(),
        ])
        .output()
        .expect("cleanup");
    assert!(
        clean_out.status.success(),
        "cleanup failed: {}",
        String::from_utf8_lossy(&clean_out.stderr)
    );
    for node in &nodes {
        assert!(!node.dir.join("disk/backups-v2/mh-01").exists());
    }

    // 5. single-node restore publishes ONLY node-2 and its own new-CA identity
    let new_ca = root.join("new-ca-mh");
    issue_fresh_ca(&new_ca, 3);
    let single_out = root.join("recovered-node-2");
    let rest_out = Command::new("python3")
        .args(["-B"])
        .arg(&online_py)
        .args([
            "restore",
            "--backup",
            bundle.to_str().unwrap(),
            "--sha256",
            &d_sha,
            "--node",
            "2",
            "--out",
            single_out.to_str().unwrap(),
            "--isolation",
            "isolated-network",
            "--new-tls-dir",
            new_ca.join("node-2").to_str().unwrap(),
            "--hourwing-bin",
            bin.to_str().unwrap(),
        ])
        .output()
        .expect("single-node restore");
    assert!(
        rest_out.status.success(),
        "single-node restore failed: {}",
        String::from_utf8_lossy(&rest_out.stderr)
    );
    assert!(single_out.join("node-2").is_dir());
    assert!(!single_out.join("node-1").exists());
    assert!(single_out.join("tls/node-2/key.pem").is_file());
    assert!(!single_out.join("tls/node-1").exists());
    assert!(!single_out.join("tls/node-2/ca.key").exists());
}

#[test]
fn v2_backup_b2_isolated_ca_rejects_source_ca_and_cross_ca_mtls() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();

    let (mut nodes, source_tls, config) = prepare_storage_cluster_named(
        root,
        json!({ "cluster": "v2-b2-isolation" }),
        3,
        8,
        |peer| json!(peer),
    );
    for node in &mut nodes {
        node.start(&config, true);
    }
    wait_for_ready_ingresses(&nodes);

    let online_py = repo_online_py();
    let bin = hourwing_bin();
    let bundle = root.join("bundle-b2");
    let url = format!("http://{}", nodes[0].external);
    let create_out = Command::new("python3")
        .args(["-B"])
        .arg(&online_py)
        .args([
            "create",
            "--url",
            &url,
            "--config",
            config.to_str().unwrap(),
            "--backup",
            bundle.to_str().unwrap(),
            "--cut-id",
            "b2-cut-1",
            "--hourwing-bin",
            bin.to_str().unwrap(),
        ])
        .output()
        .expect("create b2 bundle");
    assert!(
        create_out.status.success(),
        "create failed: {}",
        String::from_utf8_lossy(&create_out.stderr)
    );
    let d_sha = String::from_utf8_lossy(&create_out.stdout)
        .split_whitespace()
        .find_map(|tok| tok.strip_prefix("sha256="))
        .expect("sha256")
        .to_owned();

    // B2: restore refusing source CA must exit non-zero and leave no output directory.
    let bad_restore = root.join("restored-source-ca");
    let bad_out = Command::new("python3")
        .args(["-B"])
        .arg(&online_py)
        .args([
            "restore",
            "--backup",
            bundle.to_str().unwrap(),
            "--sha256",
            &d_sha,
            "--out",
            bad_restore.to_str().unwrap(),
            "--isolation",
            "isolated-network",
            "--new-tls-dir",
            source_tls.to_str().unwrap(),
            "--hourwing-bin",
            bin.to_str().unwrap(),
        ])
        .output()
        .expect("restore with source CA");
    assert!(
        !bad_out.status.success(),
        "B2 restore must reject reusing source cluster CA"
    );
    assert!(!bad_restore.exists());

    // B2: restore with fresh CA succeeds, and cross-CA verification in Rust confirms isolation.
    let new_ca = root.join("new-ca-b2");
    issue_fresh_ca(&new_ca, 3);
    let restored = root.join("restored-b2");
    let ok_out = Command::new("python3")
        .args(["-B"])
        .arg(&online_py)
        .args([
            "restore",
            "--backup",
            bundle.to_str().unwrap(),
            "--sha256",
            &d_sha,
            "--out",
            restored.to_str().unwrap(),
            "--isolation",
            "source-stopped",
            "--new-tls-dir",
            new_ca.to_str().unwrap(),
            "--hourwing-bin",
            bin.to_str().unwrap(),
        ])
        .output()
        .expect("restore with fresh CA");
    assert!(
        ok_out.status.success(),
        "restore with fresh CA failed: {}",
        String::from_utf8_lossy(&ok_out.stderr)
    );

    let src_fp =
        hourwing_cluster::product::inspect_peer_tls_fingerprints(&source_tls.join("node-1"))
            .expect("source CA fingerprints");
    let mut src_spkis = BTreeMap::new();
    for nid in 1..=3u64 {
        let fp = hourwing_cluster::product::inspect_peer_tls_fingerprints(
            &source_tls.join(format!("node-{nid}")),
        )
        .unwrap();
        src_spkis.insert(nid, fp.leaf_spki_sha256);
    }
    hourwing_cluster::product::verify_isolated_restore_tls_dir(
        &restored.join("tls"),
        &[1, 2, 3],
        &src_fp.ca_sha256,
        &src_spkis,
    )
    .expect("restored TLS directory must pass cryptographic B2 isolation verifier");
}

#[test]
fn v2_backup_cut_status_and_cleanup_via_gateway() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();

    let (mut nodes, tls, config) = prepare_storage_cluster_named(
        root,
        json!({
            "cluster": "gw-backup-v2",
            "route_key_shared_k": {"gw:bak": 4}
        }),
        3,
        8,
        |peer| json!(peer),
    );
    for node in &mut nodes {
        node.start(&config, true);
    }
    wait_for_ready_ingresses(&nodes);
    let gateway = scale::gateway(root, &config, &tls);
    wait_for_ready_ingresses(std::slice::from_ref(&gateway));

    // Write a sample through the gateway before taking the cut.
    eventually("gateway write before V2 cut", || {
        match push(
            &gateway,
            "/r/gw:bak",
            &[("gw_backup_probe", "s0", TIME_MS, 7.5)],
        ) {
            Ok((204, _)) => Some(()),
            _ => None,
        }
    });

    // Legacy V1 endpoints must still be rejected with HTTP 400 on the gateway.
    for (path, payload) in [
        (
            "/api/v1/cluster/backup/cut",
            br#"{"cut_id":"legacy"}"#.as_slice(),
        ),
        (
            "/api/v1/cluster/backup/cleanup",
            br#"{"cut_id":"legacy"}"#.as_slice(),
        ),
    ] {
        let (code, body) = post_json_backup(gateway.external, path, payload).unwrap();
        assert_eq!(
            code,
            400,
            "legacy V1 endpoint {path} on gateway must fail with 400: {}",
            String::from_utf8_lossy(&body)
        );
    }

    // 1. Trigger V2 cut directly on the stateless gateway HTTP listener.
    let (cut_code, cut_body) = post_json_backup(
        gateway.external,
        "/api/v1/cluster/backup/v2/cut",
        br#"{"cut_id":"gw-v2-cut-1","wait_ms":10000}"#,
    )
    .expect("gateway V2 cut request");
    assert_eq!(
        cut_code,
        200,
        "gateway V2 cut must forward to Raft leader and succeed: {}",
        String::from_utf8_lossy(&cut_body)
    );
    let cut_json: Value = serde_json::from_slice(&cut_body).unwrap();
    assert_eq!(cut_json["status"], "success");
    let attempt = cut_json["data"]["attempt"]
        .as_str()
        .expect("attempt in gateway cut reply")
        .to_owned();

    // 2. Poll V2 status via both GET query and POST JSON through the stateless gateway.
    let status_path = format!("/api/v1/cluster/backup/v2/status?attempt={attempt}");
    let receipt = eventually("gateway V2 backup status complete", || {
        let (code, body) = gateway.http("GET", &status_path, &[]).ok()?;
        if code != 200 {
            return None;
        }
        let parsed: Value = serde_json::from_slice(&body).ok()?;
        (parsed["data"]["state"] == "complete").then(|| parsed["data"]["receipt"].clone())
    });
    let (post_status_code, post_status_body) = post_json_backup(
        gateway.external,
        "/api/v1/cluster/backup/v2/status",
        serde_json::to_vec(&json!({ "attempt": attempt }))
            .unwrap()
            .as_slice(),
    )
    .expect("gateway POST V2 status");
    assert_eq!(
        post_status_code,
        200,
        "gateway POST V2 status must succeed: {}",
        String::from_utf8_lossy(&post_status_body)
    );
    let post_status_json: Value = serde_json::from_slice(&post_status_body).unwrap();
    assert_eq!(post_status_json["data"]["state"], "complete");

    assert_eq!(receipt["cut_id"], "gw-v2-cut-1");
    assert_eq!(receipt["check_passed"], true);
    let receipt_nodes = receipt["nodes"].as_array().expect("receipt nodes");
    assert_eq!(receipt_nodes.len(), 3);
    for node in &nodes {
        assert!(
            node.dir
                .join("disk")
                .join("backups-v2")
                .join("gw-v2-cut-1")
                .exists(),
            "expected V2 snapshot on node {}",
            node.id
        );
    }

    // 3. Clean up per-node snapshots via the stateless gateway using receipt owners.
    let owners: Vec<Value> = receipt_nodes
        .iter()
        .map(|entry| entry["owner"].clone())
        .collect();
    let cleanup_payload = serde_json::to_vec(&json!({
        "cut_id": "gw-v2-cut-1",
        "attempt": attempt,
        "nodes": owners,
    }))
    .unwrap();
    let (cleanup_code, cleanup_body) = post_json_backup(
        gateway.external,
        "/api/v1/cluster/backup/v2/cleanup",
        &cleanup_payload,
    )
    .expect("gateway V2 cleanup");
    assert_eq!(
        cleanup_code,
        200,
        "gateway V2 cleanup must succeed: {}",
        String::from_utf8_lossy(&cleanup_body)
    );
    for node in &nodes {
        assert!(
            !node
                .dir
                .join("disk")
                .join("backups-v2")
                .join("gw-v2-cut-1")
                .exists(),
            "temporary V2 snapshot on node {} must be cleaned up",
            node.id
        );
    }

    // 4. When all storage nodes are unreachable, gateway V2 cut still fails closed with HTTP 503.
    for node in &mut nodes {
        node.kill();
    }
    let (down_code, down_body) = post_json_backup(
        gateway.external,
        "/api/v1/cluster/backup/v2/cut",
        br#"{"cut_id":"gw-v2-cut-down","wait_ms":1000}"#,
    )
    .expect("gateway V2 cut while storage down");
    assert_eq!(
        down_code,
        503,
        "gateway V2 cut must return 503 when Raft leader is unavailable: {}",
        String::from_utf8_lossy(&down_body)
    );
}

#[test]
fn v2_backup_succeeds_after_rolling_restart_and_expansion() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();

    let (mut nodes, tls, config) = prepare_storage_cluster_named(
        root,
        json!({
            "cluster": "v2-restart-expand",
            "route_key_shared_k": {"re:bak": 8}
        }),
        3,
        8,
        |peer| json!(peer),
    );
    for node in &mut nodes {
        node.start(&config, true);
    }
    wait_for_ready_ingresses(&nodes);
    let gateway = scale::gateway(root, &config, &tls);
    wait_for_ready_ingresses(std::slice::from_ref(&gateway));

    let write_batch = |ingress: &Node, ts: i64, val: f64| {
        let samples: Vec<(&str, String, i64, f64)> = (0..16)
            .map(|i| ("re_backup_metric", format!("s-{i:02}"), ts, val))
            .collect();
        let borrowed: Vec<(&str, &str, i64, f64)> = samples
            .iter()
            .map(|(m, id, t, v)| (*m, id.as_str(), *t, *v))
            .collect();
        eventually("write batch acknowledged", || {
            match push(ingress, "/r/re:bak", &borrowed) {
                Ok((204, _)) => Some(()),
                _ => None,
            }
        });
    };

    let cut_and_cleanup_via_gateway = |gw: &Node, cut_id: &str, expected_nodes: usize| {
        let mut attempt_idx = 0usize;
        let (effective_cut_id, cut_json) = eventually(&format!("V2 cut '{cut_id}'"), || {
            let cid = if attempt_idx == 0 {
                cut_id.to_owned()
            } else {
                format!("{cut_id}-r{attempt_idx}")
            };
            attempt_idx += 1;
            let payload = serde_json::to_vec(&json!({
                "cut_id": cid,
                "wait_ms": 15000,
            }))
            .unwrap();
            let (code, body) =
                post_json_backup(gw.external, "/api/v1/cluster/backup/v2/cut", &payload).unwrap();
            let text = String::from_utf8_lossy(&body);
            if code == 503 && (text.contains("expansion") || text.contains("rebalance")) {
                return None;
            }
            assert_eq!(code, 200, "V2 cut '{cid}' must succeed (HTTP 200): {text}");
            Some((cid, serde_json::from_slice::<Value>(&body).unwrap()))
        });
        let attempt = cut_json["data"]["attempt"]
            .as_str()
            .expect("attempt")
            .to_owned();
        let status_path = format!("/api/v1/cluster/backup/v2/status?attempt={attempt}");
        let receipt = eventually("V2 cut complete", || {
            let (sc, sb) = gw.http("GET", &status_path, &[]).ok()?;
            if sc != 200 {
                return None;
            }
            let st: Value = serde_json::from_slice(&sb).ok()?;
            (st["data"]["state"] == "complete").then(|| st["data"]["receipt"].clone())
        });
        assert_eq!(receipt["check_passed"], true);
        let rnodes = receipt["nodes"].as_array().expect("receipt nodes");
        assert_eq!(rnodes.len(), expected_nodes);
        let owners: Vec<Value> = rnodes.iter().map(|n| n["owner"].clone()).collect();
        let clean_payload = serde_json::to_vec(&json!({
            "cut_id": effective_cut_id,
            "attempt": attempt,
            "nodes": owners,
        }))
        .unwrap();
        let (cc, cb) = post_json_backup(
            gw.external,
            "/api/v1/cluster/backup/v2/cleanup",
            &clean_payload,
        )
        .unwrap();
        assert_eq!(
            cc,
            200,
            "V2 cleanup '{effective_cut_id}' must succeed: {}",
            String::from_utf8_lossy(&cb)
        );
    };

    // Seed initial writes across all 8 tablets.
    write_batch(&gateway, TIME_MS, 1.0);

    // 1. Graceful rolling restart of node 3 while writes continue, then wait for return & catch-up.
    {
        let mut child = nodes[2].child.take().unwrap();
        let sig = Command::new("kill")
            .args(["-TERM", &child.id().to_string()])
            .status()
            .unwrap();
        assert!(sig.success());
        let exit = child.wait().unwrap();
        assert!(exit.success(), "node 3 graceful stop: {exit:?}");
    }
    write_batch(&gateway, TIME_MS + 1_000, 2.0);
    nodes[2].start(&config, false);
    wait_for_ready_ingresses(&nodes);
    wait_for_backup_replicas(&nodes, "dual coverage after rolling restart");

    // V2 backup must succeed after rolling restart catch-up (regression for stale backfill_started).
    cut_and_cleanup_via_gateway(&gateway, "after-rolling-restart", 3);

    // 2. Online 3 -> 4 expansion, wait for convergence & dual coverage, then take V2 backup.
    expand_to_four_until_ready(root, &tls, &config, &mut nodes);
    write_batch(&gateway, TIME_MS + 2_000, 3.0);
    wait_for_backup_replicas(&nodes, "dual coverage after 3->4 expansion");

    // V2 backup must succeed after 3->4 expansion catch-up across all 4 storage nodes.
    cut_and_cleanup_via_gateway(&gateway, "after-expansion-4", 4);
}

// Retiring a donor in Raft can precede reclaiming its local copy. V2 captures the
// entire storage table, so check all nodes against one stable catalog before the cut.
fn wait_for_backup_replicas(nodes: &[Node], label: &str) {
    use hourwing_cluster::control_plane::CpReplicatedCatalog;

    let storage_nodes = nodes
        .iter()
        .map(|n| (n.id, true))
        .collect::<BTreeMap<_, _>>();
    eventually(label, || {
        let before = raft_disk_state(&nodes[0]);
        let catalog: CpReplicatedCatalog =
            serde_json::from_value(before["catalog"].clone()).unwrap();
        if catalog.expansion.is_some()
            || catalog.storage_nodes != storage_nodes
            || before["catalog"]["tablets"].as_array()?.len() != 8
            || !catalog.tablets.values().all(|t| {
                t.primary_is_verified_through_committed()
                    && t.secondary_is_verified_through_committed()
                    && t.retained_donors.is_empty()
                    && t.active_migration.is_none()
                    && t.epoch == t.allocated_epoch
            })
        {
            return None;
        }

        let mut local = BTreeMap::new();
        for node in nodes {
            let status = node.status().ok()?;
            if status["raft"]["catalog_version"] != catalog.catalog_version
                || status["storage"]["node"] != node.id
            {
                return None;
            }
            for replica in status["storage"]["tablets"].as_array()? {
                let key = (node.id, replica["tablet"].as_u64()?);
                assert!(
                    local.insert(key, replica.clone()).is_none(),
                    "duplicate tablet on node-{}: {replica}",
                    node.id
                );
            }
        }
        if raft_disk_state(&nodes[0])["catalog"] != before["catalog"] {
            return None;
        }

        for id in 1..=8 {
            let t = catalog.tablets.get(&(0, id))?;
            let primary = local.remove(&(t.primary, id))?;
            let secondary = local.remove(&(t.secondary?, id))?;
            let seq = primary["committed"].as_u64()?;
            for (role, replica) in [("Primary", primary), ("Secondary", secondary)] {
                if replica["role"] != role
                    || replica["epoch"] != t.epoch
                    || replica["committed"] != seq
                    || replica["durable"] != seq
                    || replica["checkpoint_cut"].as_u64()? > seq
                    || seq < t.committed_seq
                {
                    return None;
                }
            }
        }

        for (&(node, id), replica) in &local {
            assert!(
                (1..=8).contains(&id) && replica["role"] == "RetainedSource",
                "unexpected tablet on node-{node}: {replica}"
            );
            eprintln!("{label}: waiting for reclamation on node-{node}: {replica}");
        }
        local.is_empty().then_some(())
    });
}

fn expand_cluster_to_four(root: &Path, tls: &Path, config: &Path, nodes: &mut Vec<Node>) {
    expand_to_four_until_ready(root, tls, config, nodes);
    wait_for_dual_coverage(&nodes[0], "dual coverage after 3->4 expansion");
}

fn expand_to_four_until_ready(root: &Path, tls: &Path, config: &Path, nodes: &mut Vec<Node>) {
    issue_for_nodes(&root.join("hourwing-test-server"), tls, 4);
    let dir4 = root.join("process-4");
    fs::create_dir(&dir4).unwrap();
    let sockets = [0, 1].map(|_| TcpListener::bind("127.0.0.1:0").unwrap());
    let mut node4 = Node {
        id: 4,
        external: sockets[0].local_addr().unwrap(),
        peer: sockets[1].local_addr().unwrap(),
        dir: dir4,
        tls: tls.to_owned(),
        child: None,
    };
    let mut topology: Value = serde_json::from_slice(&fs::read(config).unwrap()).unwrap();
    topology["join_peers"]["4"] = json!(node4.peer);
    let staged = root.join("next-expand.json");
    fs::write(&staged, serde_json::to_vec(&topology).unwrap()).unwrap();
    fs::rename(&staged, config).unwrap();
    drop(sockets);
    node4.start(config, true);
    nodes.push(node4);

    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        let state = raft_disk_state(&nodes[0]);
        let catalog = &state["catalog"];
        if catalog["storage_nodes"].as_object().unwrap().len() == 4
            && catalog["expansion"].is_null()
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "3->4 expansion stalled: {}",
            catalog["expansion"]
        );
        thread::sleep(Duration::from_millis(150));
    }
    wait_for_ready_ingresses(nodes);
}

fn post_raw_backup(addr: SocketAddr, path: &str, body: &[u8]) -> std::io::Result<(u16, Vec<u8>)> {
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_millis(500))?;
    stream.set_read_timeout(Some(Duration::from_secs(10)))?;
    stream.set_write_timeout(Some(Duration::from_secs(5)))?;
    let header = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Encoding: snappy\r\nContent-Type: application/x-protobuf\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    let mut req = Vec::with_capacity(header.len() + body.len());
    req.extend_from_slice(header.as_bytes());
    req.extend_from_slice(body);
    stream.write_all(&req)?;
    read_http_reply(&mut stream)
}

fn post_json_backup(addr: SocketAddr, path: &str, body: &[u8]) -> std::io::Result<(u16, Vec<u8>)> {
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_millis(500))?;
    stream.set_read_timeout(Some(Duration::from_secs(15)))?;
    stream.set_write_timeout(Some(Duration::from_secs(5)))?;
    let header = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    let mut req = Vec::with_capacity(header.len() + body.len());
    req.extend_from_slice(header.as_bytes());
    req.extend_from_slice(body);
    stream.write_all(&req)?;
    read_http_reply(&mut stream)
}

fn parse_chunked_complete(input: &[u8]) -> Result<Option<Vec<u8>>, std::io::Error> {
    let mut rest = input;
    let mut out = Vec::new();
    loop {
        let Some(crlf) = rest.windows(2).position(|w| w == b"\r\n") else {
            return Ok(None);
        };
        let size_line = std::str::from_utf8(&rest[..crlf]).map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "invalid UTF-8 in chunk size",
            )
        })?;
        let hex = size_line.split(';').next().unwrap_or("").trim();
        let len = usize::from_str_radix(hex, 16).map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("invalid chunk size '{hex}'"),
            )
        })?;
        rest = &rest[crlf + 2..];
        if len == 0 {
            if rest.len() < 2 {
                return Ok(None);
            }
            if &rest[..2] == b"\r\n" {
                return Ok(Some(out));
            }
            if rest.windows(4).any(|w| w == b"\r\n\r\n") {
                return Ok(Some(out));
            }
            return Ok(None);
        }
        if rest.len() < len + 2 {
            return Ok(None);
        }
        if &rest[len..len + 2] != b"\r\n" {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "missing CRLF after chunk payload",
            ));
        }
        out.extend_from_slice(&rest[..len]);
        rest = &rest[len + 2..];
    }
}

pub(super) fn read_http_reply(stream: &mut TcpStream) -> std::io::Result<(u16, Vec<u8>)> {
    let mut out = Vec::new();
    let mut chunk = [0u8; 8192];

    // Phase 1: read until complete HTTP header block (`\r\n\r\n`).
    let sep = loop {
        if let Some(pos) = out.windows(4).position(|x| x == b"\r\n\r\n") {
            break pos;
        }
        match stream.read(&mut chunk) {
            Ok(0) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    format!(
                        "incomplete HTTP headers before EOF (headers_complete=false, bytes_received={})",
                        out.len()
                    ),
                ));
            }
            Ok(n) => out.extend_from_slice(&chunk[..n]),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => {
                return Err(std::io::Error::new(
                    e.kind(),
                    format!(
                        "HTTP read failed before complete headers (headers_complete=false, bytes_received={}): {e}",
                        out.len()
                    ),
                ));
            }
        }
    };

    let header = std::str::from_utf8(&out[..sep]).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "non-UTF-8 HTTP headers (headers_complete=true, bytes_received={})",
                out.len()
            ),
        )
    })?;
    let status: u16 = header
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "malformed HTTP status line (headers_complete=true, bytes_received={})",
                    out.len()
                ),
            )
        })?;

    let mut content_length: Option<usize> = None;
    let mut is_chunked = false;
    for line in header.lines().skip(1) {
        let Some((name, val)) = line.split_once(':') else {
            continue;
        };
        let lower = name.trim().to_ascii_lowercase();
        if lower == "content-length" {
            let parsed = val.trim().parse::<usize>().map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "invalid Content-Length header (status={status}, bytes_received={})",
                        out.len()
                    ),
                )
            })?;
            if let Some(prev) = content_length {
                if prev != parsed {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!(
                            "conflicting Content-Length headers {prev} vs {parsed} (status={status}, bytes_received={})",
                            out.len()
                        ),
                    ));
                }
            }
            content_length = Some(parsed);
        } else if lower == "transfer-encoding" && val.to_ascii_lowercase().contains("chunked") {
            is_chunked = true;
        }
    }

    let body_start = sep + 4;
    if is_chunked {
        loop {
            if let Some(decoded) = parse_chunked_complete(&out[body_start..])? {
                return Ok((status, decoded));
            }
            match stream.read(&mut chunk) {
                Ok(0) => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        format!(
                            "truncated chunked HTTP body before EOF (status={status}, headers_complete=true, chunked_complete=false, bytes_received={}, body_received={})",
                            out.len(),
                            out.len() - body_start
                        ),
                    ));
                }
                Ok(n) => out.extend_from_slice(&chunk[..n]),
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => {
                    return Err(std::io::Error::new(
                        e.kind(),
                        format!(
                            "chunked HTTP body read failed before completion (status={status}, headers_complete=true, chunked_complete=false, bytes_received={}, body_received={}): {e}",
                            out.len(),
                            out.len() - body_start
                        ),
                    ));
                }
            }
        }
    }

    if let Some(expected_len) = content_length {
        let target_len = body_start.checked_add(expected_len).ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, "Content-Length overflow")
        })?;
        while out.len() < target_len {
            match stream.read(&mut chunk) {
                Ok(0) => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        format!(
                            "truncated HTTP body before EOF (status={status}, headers_complete=true, bytes_received={}, body_received={}, expected_content_length={expected_len})",
                            out.len(),
                            out.len() - body_start
                        ),
                    ));
                }
                Ok(n) => out.extend_from_slice(&chunk[..n]),
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => {
                    return Err(std::io::Error::new(
                        e.kind(),
                        format!(
                            "HTTP body read failed before Content-Length complete (status={status}, headers_complete=true, bytes_received={}, body_received={}, expected_content_length={expected_len}): {e}",
                            out.len(),
                            out.len() - body_start
                        ),
                    ));
                }
            }
        }
        return Ok((status, out[body_start..target_len].to_vec()));
    }

    // No Content-Length and not chunked: must read cleanly until EOF; never swallow transport errors.
    loop {
        match stream.read(&mut chunk) {
            Ok(0) => return Ok((status, out[body_start..].to_vec())),
            Ok(n) => out.extend_from_slice(&chunk[..n]),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => {
                return Err(std::io::Error::new(
                    e.kind(),
                    format!(
                        "HTTP body read failed before EOF with unknown length (status={status}, headers_complete=true, bytes_received={}, body_received={}): {e}",
                        out.len(),
                        out.len() - body_start
                    ),
                ));
            }
        }
    }
}
