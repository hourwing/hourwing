// SPDX-License-Identifier: Apache-2.0
//! Stage 2 S5-3 integration test: two-phase online consistent cluster backup cut,
//! SHA-256 verification, atomic restore, and cold restart onto the restored directories
//! under continuous writes with zero write failures and 100% pre-cut sample parity.

use super::*;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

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

    // Security & validation guards: blocked under tenant prefix, POST-only, reject path traversal.
    let (scoped_code, _) = nodes[1]
        .http("POST", "/r/s5:bak/api/v1/cluster/backup/cut", &[])
        .expect("scoped backup cut");
    assert_eq!(scoped_code, 404);
    let (get_code, _) = nodes[1]
        .http("GET", "/api/v1/cluster/backup/cut", &[])
        .expect("get backup cut");
    assert_eq!(get_code, 405);
    let (bad_code, bad_body) = post_json_backup(
        nodes[1].external,
        "/api/v1/cluster/backup/cut",
        br#"{"cut_id":"../escape"}"#,
    )
    .expect("bad cut_id");
    assert_eq!(
        bad_code,
        400,
        "invalid cut_id must fail closed: {}",
        String::from_utf8_lossy(&bad_body)
    );

    // Drive continuous writes across all 8 tablets while taking the online consistent backup.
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

    // Wait for >= 15 acknowledged batches before starting the online consistent cut.
    eventually("pre-cut writes accumulated", || {
        (acked.lock().unwrap().len() >= 15).then_some(())
    });
    let pre_cut_acked = acked.lock().unwrap().clone();

    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("..");
    let online_py = repo_root.join("tools").join("backup").join("online.py");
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

    // Temporary per-node snapshot directories must have been cleaned up automatically.
    for node in &nodes {
        let snap_dir = node.dir.join("disk").join("backups").join("s5-live-cut-1");
        assert!(
            !snap_dir.exists(),
            "temporary node snapshot {} was not cleaned up",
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

    // Offline bundle verification & atomic restore.
    let verify_out = Command::new("python3")
        .args(["-B"])
        .arg(&online_py)
        .args([
            "verify",
            "--backup",
            bundle_dir.to_str().unwrap(),
            "--sha256",
            &sha256,
        ])
        .output()
        .expect("run online.py verify");
    assert!(
        verify_out.status.success(),
        "online.py verify failed: stdout={} stderr={}",
        String::from_utf8_lossy(&verify_out.stdout),
        String::from_utf8_lossy(&verify_out.stderr)
    );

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
        ])
        .output()
        .expect("run online.py restore");
    assert!(
        restore_out.status.success(),
        "online.py restore failed: stdout={} stderr={}",
        String::from_utf8_lossy(&restore_out.stdout),
        String::from_utf8_lossy(&restore_out.stderr)
    );

    // Stop and completely wipe the original cluster's disks to prove zero shared state.
    let original_addrs: Vec<(u64, SocketAddr, SocketAddr)> =
        nodes.iter().map(|n| (n.id, n.external, n.peer)).collect();
    for node in &mut nodes {
        node.kill();
        fs::remove_dir_all(node.dir.join("disk")).unwrap();
    }

    // Boot a fresh 3-node cluster directly from the restored bundle directories.
    let restored_config = restored_dir.join("cluster.json");
    let restored_tls = restored_dir.join("tls");
    let mut restored_nodes = Vec::new();
    for (id, external, peer) in original_addrs {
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

fn post_raw_backup(addr: SocketAddr, path: &str, body: &[u8]) -> std::io::Result<(u16, Vec<u8>)> {
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_millis(500))?;
    stream.set_read_timeout(Some(Duration::from_secs(10)))?;
    stream.set_write_timeout(Some(Duration::from_secs(5)))?;
    write!(
        stream,
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Encoding: snappy\r\nContent-Type: application/x-protobuf\r\nContent-Length: {}\r\n\r\n",
        body.len()
    )?;
    stream.write_all(body)?;
    read_http_reply(&mut stream)
}

fn post_json_backup(addr: SocketAddr, path: &str, body: &[u8]) -> std::io::Result<(u16, Vec<u8>)> {
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_millis(500))?;
    stream.set_read_timeout(Some(Duration::from_secs(15)))?;
    stream.set_write_timeout(Some(Duration::from_secs(5)))?;
    write!(
        stream,
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
        body.len()
    )?;
    stream.write_all(body)?;
    read_http_reply(&mut stream)
}

fn read_http_reply(stream: &mut TcpStream) -> std::io::Result<(u16, Vec<u8>)> {
    let mut out = Vec::new();
    stream.read_to_end(&mut out)?;
    let sep = out
        .windows(4)
        .position(|x| x == b"\r\n\r\n")
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "no HTTP header"))?;
    let header = std::str::from_utf8(&out[..sep]).unwrap_or("");
    let status = header
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(500);
    Ok((status, out[sep + 4..].to_vec()))
}
