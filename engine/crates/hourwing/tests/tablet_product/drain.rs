// SPDX-License-Identifier: Apache-2.0
//! Stage 2 S5-1 integration tests: graceful node drain/undrain and disk watermark protection
//! on real multi-process RF=2 clusters under continuous writes.

use super::*;
use std::sync::atomic::{AtomicBool, Ordering};

#[path = "drain/relocation_generation.rs"]
mod relocation_generation;

#[test]
fn s5_graceful_node_drain_and_undrain_under_writes() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();

    let (mut nodes, _tls, config) = prepare_storage_cluster_named(
        root,
        json!({
            "cluster": "s5-drain",
            "route_key_shared_k": {"s5:drain": 8}
        }),
        4,
        8,
        |peer| json!(peer),
    );
    for node in &mut nodes {
        node.start(&config, true);
    }
    wait_for_ready_ingresses(&nodes);

    let route = "/r/s5:drain";
    eventually("RouteKey registration", || {
        match push(&nodes[1], route, &[]) {
            Ok((204, _)) => Some(()),
            _ => None,
        }
    });

    // Security & method checks: tenant-scoped drain path returns 404; GET returns 405.
    let (scoped_status, _) = nodes[1]
        .http("POST", "/r/s5:drain/api/v1/cluster/nodes/4/drain", &[])
        .expect("scoped drain");
    assert_eq!(scoped_status, 404);
    let (get_status, _) = nodes[1]
        .http("GET", "/api/v1/cluster/nodes/4/drain", &[])
        .expect("get drain");
    assert_eq!(get_status, 405);

    // Confirm node 4 initially owns both primaries and secondaries.
    let initial_status = cluster_status(&nodes[1]).expect("initial status");
    let init_n4 = initial_status["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|n| n["node_id"].as_u64() == Some(4))
        .unwrap();
    assert!(
        init_n4["primary_tablets"].as_u64().unwrap_or(0) > 0
            && init_n4["secondary_tablets"].as_u64().unwrap_or(0) > 0,
        "expected node 4 to start with primaries and secondaries: {init_n4}"
    );

    // Drive continuous writes across all 8 tablets through node 2 and node 3.
    let stop = Arc::new(AtomicBool::new(false));
    let acked = Arc::new(std::sync::Mutex::new(Vec::<(i64, f64)>::new()));
    let writer_stop = Arc::clone(&stop);
    let writer_acked = Arc::clone(&acked);
    let target_addrs = [nodes[1].external, nodes[2].external];
    let writer = thread::spawn(move || {
        let mut seq = 0i64;
        while !writer_stop.load(Ordering::Relaxed) {
            let ts = TIME_MS + seq * 1_000;
            let val = seq as f64;
            let mut raw = Vec::new();
            for s in 0..16 {
                let series_id = format!("s-{s:02}");
                encode_series(
                    &mut raw,
                    &[("__name__", "s5_drain_metric"), ("s", &series_id)],
                    &[Sample {
                        timestamp: ts,
                        value: val,
                    }],
                );
            }
            let body = snappy_compress(&raw);
            let addr = target_addrs[(seq as usize) % target_addrs.len()];
            if let Ok((204, _)) = post_raw_drain(addr, "/r/s5:drain/api/v1/write", &body) {
                writer_acked.lock().unwrap().push((ts, val));
            }
            seq += 1;
            thread::sleep(Duration::from_millis(25));
        }
    });

    thread::sleep(Duration::from_millis(600));

    // Drain node 4 using the real `hourwing drain --node 4 --wait` CLI subcommand.
    let url = format!("http://{}", nodes[1].external);
    let drain_out = Command::new(env!("CARGO_BIN_EXE_hourwing"))
        .args([
            "drain",
            "--node",
            "4",
            "--url",
            &url,
            "--wait",
            "--timeout",
            "45",
        ])
        .output()
        .expect("run hourwing drain");
    assert!(
        drain_out.status.success(),
        "hourwing drain failed: stdout={} stderr={}",
        String::from_utf8_lossy(&drain_out.stdout),
        String::from_utf8_lossy(&drain_out.stderr)
    );

    // Verify status JSON, CLI status display, and node 4 `/metrics`.
    let drained_status = cluster_status(&nodes[1]).expect("drained status");
    let drained_n4 = drained_status["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|n| n["node_id"].as_u64() == Some(4))
        .unwrap();
    assert_eq!(drained_n4["draining"].as_bool(), Some(true));
    assert_eq!(drained_n4["primary_tablets"].as_u64(), Some(0));
    assert_eq!(drained_n4["secondary_tablets"].as_u64(), Some(0));
    assert_eq!(drained_n4["poisoned"].as_bool(), Some(false));

    let (m_code, m_body) = nodes[3].http("GET", "/metrics", &[]).expect("n4 metrics");
    assert_eq!(m_code, 200);
    let metrics_text = String::from_utf8_lossy(&m_body);
    assert!(
        metrics_text.contains("hourwing_node_draining 1"),
        "expected hourwing_node_draining 1 on node 4: {metrics_text}"
    );

    let cli_status = Command::new(env!("CARGO_BIN_EXE_hourwing"))
        .args(["status", "--url", &url])
        .output()
        .expect("run hourwing status");
    assert!(cli_status.status.success());
    let cli_stdout = String::from_utf8_lossy(&cli_status.stdout);
    assert!(
        cli_stdout.contains("DRAINING"),
        "expected DRAINING in hourwing status output:\n{cli_stdout}"
    );

    // Draining node 3 succeeds (leaves 1 & 2); draining node 2 MUST fail closed (400).
    let (d3_code, _) = nodes[1]
        .http("POST", "/api/v1/cluster/nodes/3/drain", &[])
        .expect("drain 3");
    assert_eq!(d3_code, 200);
    let (d2_code, d2_body) = nodes[1]
        .http("POST", "/api/v1/cluster/nodes/2/drain", &[])
        .expect("drain 2");
    assert_eq!(
        d2_code,
        400,
        "draining below 2 healthy nodes must fail closed: {}",
        String::from_utf8_lossy(&d2_body)
    );
    let (u3_code, _) = nodes[1]
        .http("POST", "/api/v1/cluster/nodes/3/undrain", &[])
        .expect("undrain 3");
    assert_eq!(u3_code, 200);

    // Undrain node 4 via CLI and confirm tablets rebalance back onto it.
    let undrain_out = Command::new(env!("CARGO_BIN_EXE_hourwing"))
        .args(["undrain", "--node", "4", "--url", &url])
        .output()
        .expect("run hourwing undrain");
    assert!(
        undrain_out.status.success(),
        "hourwing undrain failed: stderr={}",
        String::from_utf8_lossy(&undrain_out.stderr)
    );

    eventually("node 4 rebalanced after undrain", || {
        let st = cluster_status(&nodes[1]).ok()?;
        let n4 = st["nodes"]
            .as_array()?
            .iter()
            .find(|n| n["node_id"].as_u64() == Some(4))?;
        (n4["draining"].as_bool() == Some(false)
            && n4["primary_tablets"].as_u64().unwrap_or(0) > 0
            && n4["secondary_tablets"].as_u64().unwrap_or(0) > 0)
            .then_some(())
    });

    stop.store(true, Ordering::Relaxed);
    writer.join().unwrap();

    // Verify 100% acknowledged sample parity across drain + undrain.
    let recorded = acked.lock().unwrap().clone();
    assert!(
        recorded.len() >= 15,
        "expected >= 15 acknowledged batches during drain/undrain, got {}",
        recorded.len()
    );
    let min_ts = recorded.first().unwrap().0 / 1000;
    let max_ts = recorded.last().unwrap().0 / 1000;
    let query_path = format!(
        "/r/s5:drain/api/v1/query_range?query=s5_drain_metric%7Bs%3D%22s-00%22%7D&start={min_ts}&end={max_ts}&step=1"
    );
    let (status, body) = nodes[1].http("GET", &query_path, &[]).expect("query_range");
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    let parsed: Value = serde_json::from_slice(&body).unwrap();
    let values = parsed["data"]["result"][0]["values"].as_array().unwrap();
    let got: BTreeMap<i64, f64> = values
        .iter()
        .map(|pair| {
            (
                (pair[0].as_f64().unwrap() * 1000.0).round() as i64,
                pair[1].as_str().unwrap().parse::<f64>().unwrap(),
            )
        })
        .collect();
    for (ts, val) in &recorded {
        assert_eq!(
            got.get(ts).copied(),
            Some(*val),
            "acknowledged sample at {ts} missing after drain/undrain"
        );
    }
}

#[test]
fn s5_disk_watermarks_protect_high_and_evacuate_critical_fail_closed() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let usage_file = root.join("node1-disk-usage");
    fs::write(&usage_file, "40").unwrap();
    let ok_file = root.join("healthy-disk-usage");
    fs::write(&ok_file, "30").unwrap();

    let (mut nodes, _tls, config) = prepare_storage_cluster_named(
        root,
        json!({
            "cluster": "s5-watermarks",
            "route_key_shared_k": {"s5:disk": 8},
            "disk_high_watermark_percent": 85,
            "disk_critical_watermark_percent": 95
        }),
        3,
        8,
        |peer| json!(peer),
    );
    let usage_str = usage_file.to_str().unwrap().to_owned();
    let ok_str = ok_file.to_str().unwrap().to_owned();
    nodes[0].start_with_options_and_env(
        &config,
        true,
        &[],
        &[("HOURWING_TEST_DISK_USAGE_FILE", &usage_str)],
    );
    nodes[1].start_with_options_and_env(
        &config,
        true,
        &[],
        &[("HOURWING_TEST_DISK_USAGE_FILE", &ok_str)],
    );
    nodes[2].start_with_options_and_env(
        &config,
        true,
        &[],
        &[("HOURWING_TEST_DISK_USAGE_FILE", &ok_str)],
    );
    wait_for_ready_ingresses(&nodes);

    let route = "/r/s5:disk";
    eventually("RouteKey registration", || {
        match push(&nodes[1], route, &[]) {
            Ok((204, _)) => Some(()),
            _ => None,
        }
    });

    // Step 1: High watermark (88%) reports state=1, keeps existing tablets, and still accepts writes.
    fs::write(&usage_file, "88").unwrap();
    eventually("high watermark observed on node 1", || {
        let st = cluster_status(&nodes[1]).ok()?;
        let high = st["raft"]["disk_watermarks"]["high_nodes"].as_array()?;
        high.iter().any(|v| v.as_u64() == Some(1)).then_some(())
    });
    let (m_code, m_body) = nodes[0].http("GET", "/metrics", &[]).expect("n1 metrics");
    assert_eq!(m_code, 200);
    let m_text = String::from_utf8_lossy(&m_body);
    assert!(
        m_text.contains("hourwing_disk_watermark_state 1"),
        "expected watermark state 1 on node 1: {m_text}"
    );
    // Writes still succeed at high watermark.
    let mut pre_raw = Vec::new();
    for s in 0..8 {
        let sid = format!("s-{s:02}");
        encode_series(
            &mut pre_raw,
            &[("__name__", "s5_disk_metric"), ("s", &sid)],
            &[Sample {
                timestamp: TIME_MS,
                value: 1.0,
            }],
        );
    }
    let pre_body = snappy_compress(&pre_raw);
    let (pre_code, _) = post_raw_drain(nodes[1].external, "/r/s5:disk/api/v1/write", &pre_body)
        .expect("write at high watermark");
    assert_eq!(pre_code, 204);

    // Step 2: Cross critical watermark (96%) under active writes.
    let stop = Arc::new(AtomicBool::new(false));
    let acked = Arc::new(std::sync::Mutex::new(vec![(TIME_MS, 1.0)]));
    let saw_rejected = Arc::new(AtomicBool::new(false));
    let writer_stop = Arc::clone(&stop);
    let writer_acked = Arc::clone(&acked);
    let writer_rej = Arc::clone(&saw_rejected);
    let target_addrs = [nodes[1].external, nodes[2].external];
    let writer = thread::spawn(move || {
        let mut seq = 1i64;
        while !writer_stop.load(Ordering::Relaxed) {
            let ts = TIME_MS + seq * 1_000;
            let val = (seq + 1) as f64;
            let mut raw = Vec::new();
            for s in 0..8 {
                let sid = format!("s-{s:02}");
                encode_series(
                    &mut raw,
                    &[("__name__", "s5_disk_metric"), ("s", &sid)],
                    &[Sample {
                        timestamp: ts,
                        value: val,
                    }],
                );
            }
            let body = snappy_compress(&raw);
            let addr = target_addrs[(seq as usize) % target_addrs.len()];
            match post_raw_drain(addr, "/r/s5:disk/api/v1/write", &body) {
                Ok((204, _)) => writer_acked.lock().unwrap().push((ts, val)),
                Ok((503, _)) => writer_rej.store(true, Ordering::Relaxed),
                _ => {}
            }
            seq += 1;
            thread::sleep(Duration::from_millis(25));
        }
    });

    fs::write(&usage_file, "96").unwrap();

    // Wait for node 1 to be completely evacuated onto {2, 3} with ZERO pool poisoning.
    let deadline = Instant::now() + Duration::from_secs(45);
    let mut evacuated = false;
    let mut last_status = json!({});
    while Instant::now() < deadline {
        if let Ok(st) = cluster_status(&nodes[1]) {
            let tablets = st["tablets"].as_array().cloned().unwrap_or_default();
            let p1 = tablets
                .iter()
                .filter(|t| t["primary_node"].as_u64() == Some(1))
                .count();
            let s1 = tablets
                .iter()
                .filter(|t| t["secondary_node"].as_u64() == Some(1))
                .count();
            let all_caught_up = tablets.len() == 8
                && tablets.iter().all(|t| {
                    t["primary_caught_up"].as_bool() == Some(true)
                        && t["secondary_caught_up"].as_bool() == Some(true)
                });
            let evacs = st["raft"]["disk_watermarks"]["evacuations_triggered"]
                .as_u64()
                .unwrap_or(0);
            last_status = st;
            if p1 == 0 && s1 == 0 && all_caught_up && evacs >= 1 {
                evacuated = true;
                break;
            }
        }
        thread::sleep(Duration::from_millis(300));
    }

    assert!(
        evacuated,
        "critical-disk node 1 was not evacuated within 45s: {last_status}"
    );
    // Let post-evacuation writes succeed cleanly on {2, 3}.
    let post_before = acked.lock().unwrap().len();
    thread::sleep(Duration::from_millis(500));
    stop.store(true, Ordering::Relaxed);
    writer.join().unwrap();

    let recorded = acked.lock().unwrap().clone();
    assert!(
        recorded.len() > post_before,
        "writes must resume succeeding on surviving peers {{2, 3}} after critical-disk evacuation"
    );

    // Node 1 MUST remain unpoisoned and report watermark state 2 while at 96%.
    let n1_after = last_status["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|n| n["node_id"].as_u64() == Some(1))
        .unwrap();
    assert_eq!(n1_after["poisoned"].as_bool(), Some(false));
    let (_, m2_body) = nodes[0].http("GET", "/metrics", &[]).expect("n1 metrics 2");
    assert!(
        String::from_utf8_lossy(&m2_body).contains("hourwing_disk_watermark_state 2"),
        "expected watermark state 2 on critical node 1"
    );

    // Clearing disk usage below hysteresis returns node 1 to state 0.
    fs::write(&usage_file, "40").unwrap();
    eventually("node 1 disk watermark clears to ok", || {
        let (_, body) = nodes[0].http("GET", "/metrics", &[]).ok()?;
        String::from_utf8_lossy(&body)
            .contains("hourwing_disk_watermark_state 0")
            .then_some(())
    });

    // Verify 100% acknowledged sample parity.
    let min_ts = recorded.first().unwrap().0 / 1000;
    let max_ts = recorded.last().unwrap().0 / 1000;
    let query_path = format!(
        "/r/s5:disk/api/v1/query_range?query=s5_disk_metric%7Bs%3D%22s-00%22%7D&start={min_ts}&end={max_ts}&step=1"
    );
    let (status, body) = nodes[1].http("GET", &query_path, &[]).expect("query_range");
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    let parsed: Value = serde_json::from_slice(&body).unwrap();
    let values = parsed["data"]["result"][0]["values"].as_array().unwrap();
    let got: BTreeMap<i64, f64> = values
        .iter()
        .map(|pair| {
            (
                (pair[0].as_f64().unwrap() * 1000.0).round() as i64,
                pair[1].as_str().unwrap().parse::<f64>().unwrap(),
            )
        })
        .collect();
    for (ts, val) in &recorded {
        assert_eq!(
            got.get(ts).copied(),
            Some(*val),
            "acknowledged sample at {ts} missing after critical-disk evacuation"
        );
    }
}

fn post_raw_drain(addr: SocketAddr, path: &str, body: &[u8]) -> std::io::Result<(u16, Vec<u8>)> {
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_millis(500))?;
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    stream.set_write_timeout(Some(Duration::from_secs(5)))?;
    write!(
        stream,
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Encoding: snappy\r\nContent-Type: application/x-protobuf\r\nContent-Length: {}\r\n\r\n",
        body.len()
    )?;
    stream.write_all(body)?;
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

fn cluster_status(node: &Node) -> std::io::Result<Value> {
    let (status, body) = node.http("GET", "/api/v1/status/cluster", &[])?;
    if status != 200 {
        return Err(std::io::Error::other(format!(
            "GET /api/v1/status/cluster returned {status}"
        )));
    }
    let parsed: Value = serde_json::from_slice(&body).map_err(std::io::Error::other)?;
    Ok(parsed["data"].clone())
}
