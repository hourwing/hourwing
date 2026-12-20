// SPDX-License-Identifier: Apache-2.0

use super::*;
use std::sync::atomic::{AtomicBool, Ordering};

#[test]
fn w6_slow_disk_evacuates_primaries_and_secondaries_under_writes_with_zero_acked_loss() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let delay_file = root.join("node1-sync-delay-ms");
    fs::write(&delay_file, "0").unwrap();

    let (mut nodes, _tls, config) = prepare_storage_cluster_named(
        root,
        json!({
            "cluster": "w6-slow-disk",
            "route_key_shared_k": {"w6:slow": 8}
        }),
        3,
        8,
        |peer| json!(peer),
    );
    let delay_str = delay_file.to_str().unwrap().to_owned();
    nodes[0].start_with_options_and_env(
        &config,
        true,
        &[],
        &[("HOURWING_TEST_SYNC_DELAY_FILE", &delay_str)],
    );
    nodes[1].start(&config, true);
    nodes[2].start(&config, true);
    wait_for_ready_ingresses(&nodes);

    // Register route and verify Node 1 initially holds primaries.
    let route = "/r/w6:slow";
    eventually("RouteKey registration", || {
        match push(&nodes[1], route, &[]) {
            Ok((204, _)) => Some(()),
            _ => None,
        }
    });
    let initial_status = cluster_status(&nodes[1]).expect("cluster status");
    let init_p1 = initial_status["tablets"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|t| t["primary_node"].as_u64() == Some(1))
        .count();
    assert!(
        init_p1 > 0,
        "expected node 1 to start with primaries: {initial_status}"
    );

    // Drive sustained writes across all 8 tablets so sync telemetry flows on all 3 nodes.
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
                    &[("__name__", "w6_slow_disk_metric"), ("s", &series_id)],
                    &[Sample {
                        timestamp: ts,
                        value: val,
                    }],
                );
            }
            let body = snappy_compress(&raw);
            let addr = target_addrs[(seq as usize) % target_addrs.len()];
            if let Ok((204, _)) = post_raw(addr, "/r/w6:slow/api/v1/write", &body) {
                writer_acked.lock().unwrap().push((ts, val));
            }
            seq += 1;
            thread::sleep(Duration::from_millis(25));
        }
    });

    // Warm up 2.5 s with all disks healthy so peers establish a low baseline sync latency.
    thread::sleep(Duration::from_millis(2500));

    // Inject sustained 85 ms slow-disk delay on Node 1 ONLY.
    fs::write(&delay_file, "85").unwrap();

    // Wait for control plane to flag Node 1 suspect and evacuate ALL primaries (and secondaries)
    // off Node 1 onto the healthy pair (Node 2, Node 3).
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
            let migrations = st["raft"]["slow_disk"]["migrations_triggered"]
                .as_u64()
                .unwrap_or(0);
            last_status = st;
            if p1 == 0 && s1 == 0 && all_caught_up && migrations >= 1 {
                evacuated = true;
                break;
            }
        }
        thread::sleep(Duration::from_millis(300));
    }

    // Clear delay before stopping writer so shutdown is fast.
    fs::write(&delay_file, "0").unwrap();
    stop.store(true, Ordering::Relaxed);
    writer.join().unwrap();

    assert!(
        evacuated,
        "slow-disk Node 1 was not fully evacuated within 45s: {last_status}"
    );

    // Every acknowledged sample must read back cleanly with zero loss.
    let recorded = acked.lock().unwrap().clone();
    assert!(
        recorded.len() >= 20,
        "expected >= 20 acknowledged write batches during slow-disk test, got {}",
        recorded.len()
    );
    let min_ts = recorded.first().unwrap().0 / 1000;
    let max_ts = recorded.last().unwrap().0 / 1000;
    let query_path = format!(
        "/r/w6:slow/api/v1/query_range?query=w6_slow_disk_metric%7Bs%3D%22s-00%22%7D&start={min_ts}&end={max_ts}&step=1"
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
            "acknowledged sample at {ts} missing or wrong after slow-disk evacuation"
        );
    }
}

fn post_raw(addr: SocketAddr, path: &str, body: &[u8]) -> std::io::Result<(u16, Vec<u8>)> {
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
        .ok_or_else(|| std::io::Error::other("missing HTTP headers"))?;
    let header = std::str::from_utf8(&out[..sep]).map_err(std::io::Error::other)?;
    let status = header
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| std::io::Error::other("invalid HTTP status"))?;
    Ok((status, out[sep + 4..].to_vec()))
}

fn cluster_status(node: &Node) -> std::io::Result<Value> {
    let (status, body) = node.http("GET", "/api/v1/status/cluster", &[])?;
    if status != 200 {
        return Err(std::io::Error::other(format!("HTTP {status}")));
    }
    let parsed: Value = serde_json::from_slice(&body).map_err(std::io::Error::other)?;
    Ok(parsed["data"].clone())
}
