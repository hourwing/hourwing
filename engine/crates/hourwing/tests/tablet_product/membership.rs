// SPDX-License-Identifier: Apache-2.0
//! Stage 2 S5-2 integration tests: drained storage-learner removal and online Raft voter
//! relocation (`{1,2,3} -> joint -> {2,3,4}`) under continuous writes, surviving permanent
//! shutdown of the departing voter and full cluster restart on the surviving voters.

use super::*;
use std::sync::atomic::{AtomicBool, Ordering};

#[path = "membership/founding_move.rs"]
mod founding_move;

#[test]
fn s5_drain_and_remove_storage_learner_under_writes() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();

    let (mut nodes, _tls, config) = prepare_storage_cluster_named(
        root,
        json!({
            "cluster": "s5-remove",
            "route_key_shared_k": {"s5:rm": 8}
        }),
        4,
        8,
        |peer| json!(peer),
    );
    for node in &mut nodes {
        node.start(&config, true);
    }
    wait_for_ready_ingresses(&nodes);

    let route = "/r/s5:rm";
    eventually("RouteKey registration", || {
        match push(&nodes[1], route, &[]) {
            Ok((204, _)) => Some(()),
            _ => None,
        }
    });

    // Fail-closed guards: cannot remove an active Raft voter (node 1) or undrained learner (node 4).
    let (v_code, v_body) = nodes[1]
        .http("POST", "/api/v1/cluster/nodes/1/remove", &[])
        .expect("remove active voter");
    assert_eq!(
        v_code,
        400,
        "removing active voter must fail closed: {}",
        String::from_utf8_lossy(&v_body)
    );
    let (u_code, u_body) = nodes[1]
        .http("POST", "/api/v1/cluster/nodes/4/remove", &[])
        .expect("remove undrained learner");
    assert_eq!(
        u_code,
        400,
        "removing undrained learner must fail closed: {}",
        String::from_utf8_lossy(&u_body)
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
                let sid = format!("s-{s:02}");
                encode_series(
                    &mut raw,
                    &[("__name__", "s5_remove_metric"), ("s", &sid)],
                    &[Sample {
                        timestamp: ts,
                        value: val,
                    }],
                );
            }
            let body = snappy_compress(&raw);
            let addr = target_addrs[(seq as usize) % target_addrs.len()];
            if let Ok((204, _)) = post_raw_mem(addr, "/r/s5:rm/api/v1/write", &body) {
                writer_acked.lock().unwrap().push((ts, val));
            }
            seq += 1;
            thread::sleep(Duration::from_millis(25));
        }
    });

    thread::sleep(Duration::from_millis(500));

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
        "drain failed: stderr={}",
        String::from_utf8_lossy(&drain_out.stderr)
    );

    let remove_out = Command::new(env!("CARGO_BIN_EXE_hourwing"))
        .args(["remove", "--node", "4", "--url", &url])
        .output()
        .expect("run hourwing remove");
    assert!(
        remove_out.status.success(),
        "remove failed: stdout={} stderr={}",
        String::from_utf8_lossy(&remove_out.stdout),
        String::from_utf8_lossy(&remove_out.stderr)
    );

    // Permanently stop removed learner node 4; cluster must stay writable and healthy on {1,2,3}.
    nodes[3].kill();
    let count_at_kill = acked.lock().unwrap().len();
    thread::sleep(Duration::from_millis(700));

    let status = cluster_status(&nodes[1]).expect("cluster status after remove");
    assert_eq!(status["raft"]["members"], json!([1, 2, 3]));
    assert_eq!(status["raft"]["learners"], json!([]));
    assert_eq!(status["raft"]["storage_nodes"], json!([1, 2, 3]));
    assert_eq!(status["raft"]["removed_nodes"], json!([4]));
    assert_eq!(status["nodes"].as_array().unwrap().len(), 3);

    stop.store(true, Ordering::Relaxed);
    writer.join().unwrap();

    let recorded = acked.lock().unwrap().clone();
    assert!(
        recorded.len() > count_at_kill,
        "writes must keep succeeding after removed learner node 4 stops"
    );
    verify_range_parity(&nodes[1], "/r/s5:rm", "s5_remove_metric", &recorded);
}

#[test]
fn s5_online_voter_relocation_survives_departing_voter_shutdown_and_restart() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();

    let (mut nodes, _tls, config) = prepare_storage_cluster_named(
        root,
        json!({
            "cluster": "s5-relocate",
            "route_key_shared_k": {"s5:reloc": 8}
        }),
        4,
        8,
        |peer| json!(peer),
    );
    for node in &mut nodes {
        node.start(&config, true);
    }
    wait_for_ready_ingresses(&nodes);

    let route = "/r/s5:reloc";
    eventually("RouteKey registration", || {
        match push(&nodes[1], route, &[]) {
            Ok((204, _)) => Some(()),
            _ => None,
        }
    });

    // Security & validation checks.
    let (scoped_code, _) = nodes[1]
        .http("POST", "/r/s5:reloc/api/v1/cluster/voters/relocate", &[])
        .expect("scoped relocate");
    assert_eq!(scoped_code, 404);
    let (get_code, _) = nodes[1]
        .http("GET", "/api/v1/cluster/voters/relocate", &[])
        .expect("get relocate");
    assert_eq!(get_code, 405);
    let (bad_code, _) = post_json(
        nodes[1].external,
        "/api/v1/cluster/voters/relocate",
        br#"{"old_voter":4,"new_voter":1}"#,
    )
    .expect("invalid relocate");
    assert_eq!(bad_code, 400);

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
                let sid = format!("s-{s:02}");
                encode_series(
                    &mut raw,
                    &[("__name__", "s5_reloc_metric"), ("s", &sid)],
                    &[Sample {
                        timestamp: ts,
                        value: val,
                    }],
                );
            }
            let body = snappy_compress(&raw);
            let addr = target_addrs[(seq as usize) % target_addrs.len()];
            if let Ok((204, _)) = post_raw_mem(addr, "/r/s5:reloc/api/v1/write", &body) {
                writer_acked.lock().unwrap().push((ts, val));
            }
            seq += 1;
            thread::sleep(Duration::from_millis(25));
        }
    });

    thread::sleep(Duration::from_millis(500));

    // Relocate Raft voter 1 -> 4 online via CLI (joint consensus [{1,2,3},{2,3,4}] -> {2,3,4}).
    let url = format!("http://{}", nodes[1].external);
    let relocate_out = Command::new(env!("CARGO_BIN_EXE_hourwing"))
        .args(["relocate-voter", "--from", "1", "--to", "4", "--url", &url])
        .output()
        .expect("run hourwing relocate-voter");
    assert!(
        relocate_out.status.success(),
        "relocate-voter failed: stdout={} stderr={}",
        String::from_utf8_lossy(&relocate_out.stdout),
        String::from_utf8_lossy(&relocate_out.stderr)
    );

    // Wait for Raft leadership to reside among {2, 3, 4} and membership to show [2, 3, 4].
    eventually("relocated voter set {2, 3, 4} active", || {
        let st = cluster_status(&nodes[1]).ok()?;
        let leader = st["raft"]["leader"].as_u64()?;
        (st["raft"]["members"] == json!([2, 3, 4])
            && st["raft"]["learners"] == json!([1])
            && matches!(leader, 2..=4))
        .then_some(())
    });

    // Now drain and remove old voter node 1 cleanly.
    let drain_out = Command::new(env!("CARGO_BIN_EXE_hourwing"))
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
        .expect("run hourwing drain node 1");
    assert!(
        drain_out.status.success(),
        "drain node 1 failed: stderr={}",
        String::from_utf8_lossy(&drain_out.stderr)
    );

    let remove_out = Command::new(env!("CARGO_BIN_EXE_hourwing"))
        .args(["remove", "--node", "1", "--url", &url])
        .output()
        .expect("run hourwing remove node 1");
    assert!(
        remove_out.status.success(),
        "remove node 1 failed: stdout={} stderr={}",
        String::from_utf8_lossy(&remove_out.stdout),
        String::from_utf8_lossy(&remove_out.stderr)
    );

    // Permanently stop old voter node 1 and verify writes continue uninterrupted on {2, 3, 4}.
    nodes[0].kill();
    let count_after_kill = acked.lock().unwrap().len();
    thread::sleep(Duration::from_millis(800));
    stop.store(true, Ordering::Relaxed);
    writer.join().unwrap();

    let mut recorded = acked.lock().unwrap().clone();
    assert!(
        recorded.len() > count_after_kill,
        "writes must succeed with departed voter node 1 permanently stopped"
    );

    // Full restart of surviving voters {2, 3, 4} with node 1 never coming back!
    for node in &mut nodes[1..=3] {
        node.kill();
    }
    for node in &mut nodes[1..=3] {
        node.start(&config, false);
    }
    wait_for_ready_ingresses(&nodes[1..=3]);

    // Verify surviving {2, 3, 4} elect a leader among {2, 3, 4} and accept fresh writes.
    eventually("restarted voters {2, 3, 4} elect leader", || {
        let st = cluster_status(&nodes[1]).ok()?;
        let leader = st["raft"]["leader"].as_u64()?;
        (st["raft"]["members"] == json!([2, 3, 4])
            && st["raft"]["learners"] == json!([])
            && st["raft"]["removed_nodes"] == json!([1])
            && matches!(leader, 2..=4))
        .then_some(())
    });

    let post_ts = recorded.last().unwrap().0 + 1_000;
    let post_val = 9999.0;
    let mut post_raw = Vec::new();
    for s in 0..16 {
        let sid = format!("s-{s:02}");
        encode_series(
            &mut post_raw,
            &[("__name__", "s5_reloc_metric"), ("s", &sid)],
            &[Sample {
                timestamp: post_ts,
                value: post_val,
            }],
        );
    }
    let post_body = snappy_compress(&post_raw);
    eventually("post-restart write on {2, 3, 4}", || {
        match post_raw_mem(nodes[3].external, "/r/s5:reloc/api/v1/write", &post_body) {
            Ok((204, _)) => Some(()),
            _ => None,
        }
    });
    recorded.push((post_ts, post_val));

    // Verify 100% acknowledged sample parity through relocation, removal, and restart.
    verify_range_parity(&nodes[3], "/r/s5:reloc", "s5_reloc_metric", &recorded);
}

fn verify_range_parity(node: &Node, route: &str, metric: &str, recorded: &[(i64, f64)]) {
    assert!(
        recorded.len() >= 10,
        "expected >= 10 acknowledged batches, got {}",
        recorded.len()
    );
    let min_ts = recorded.first().unwrap().0 / 1000;
    let max_ts = recorded.last().unwrap().0 / 1000;
    let query_path = format!(
        "{route}/api/v1/query_range?query={metric}%7Bs%3D%22s-00%22%7D&start={min_ts}&end={max_ts}&step=1"
    );
    let (status, body) = node.http("GET", &query_path, &[]).expect("query_range");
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
    for (ts, val) in recorded {
        assert_eq!(
            got.get(ts).copied(),
            Some(*val),
            "acknowledged sample at {ts} missing or mismatched"
        );
    }
}

fn post_raw_mem(addr: SocketAddr, path: &str, body: &[u8]) -> std::io::Result<(u16, Vec<u8>)> {
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_millis(500))?;
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    stream.set_write_timeout(Some(Duration::from_secs(5)))?;
    write!(
        stream,
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Encoding: snappy\r\nContent-Type: application/x-protobuf\r\nContent-Length: {}\r\n\r\n",
        body.len()
    )?;
    stream.write_all(body)?;
    read_http_response(&mut stream)
}

fn post_json(addr: SocketAddr, path: &str, body: &[u8]) -> std::io::Result<(u16, Vec<u8>)> {
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_millis(500))?;
    stream.set_read_timeout(Some(Duration::from_secs(15)))?;
    stream.set_write_timeout(Some(Duration::from_secs(5)))?;
    write!(
        stream,
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
        body.len()
    )?;
    stream.write_all(body)?;
    read_http_response(&mut stream)
}

fn read_http_response(stream: &mut TcpStream) -> std::io::Result<(u16, Vec<u8>)> {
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
