// SPDX-License-Identifier: Apache-2.0

use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

fn metric_value(text: &str, name: &str) -> Option<f64> {
    text.lines().find_map(|line| {
        let mut parts = line.split_whitespace();
        let key = parts.next()?;
        let val = parts.next()?;
        (key == name).then(|| val.parse::<f64>().ok()).flatten()
    })
}

fn http_get_addr(addr: SocketAddr, path: &str) -> std::io::Result<(u16, Vec<u8>)> {
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_millis(500))?;
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    stream.set_write_timeout(Some(Duration::from_secs(5)))?;
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
    )?;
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

fn push_series_batch(
    node: &Node,
    scope: &str,
    metric: &str,
    prefix: &str,
    count: usize,
    timestamp_ms: i64,
    value: f64,
) -> std::io::Result<(u16, Vec<u8>)> {
    let mut raw = Vec::new();
    for i in 0..count {
        let pod = format!("{prefix}-pod-{i:04}");
        let svc = format!("{prefix}-svc-{}", i % 4);
        encode_series(
            &mut raw,
            &[
                ("__name__", metric),
                ("pod", pod.as_str()),
                ("service", svc.as_str()),
            ],
            &[Sample {
                timestamp: timestamp_ms,
                value,
            }],
        );
    }
    node.http(
        "POST",
        &format!("{scope}/api/v1/write"),
        &snappy_compress(&raw),
    )
}

#[test]
fn w5_storage_weighted_scheduler_reserves_lanes_and_isolates_tenants_and_products() {
    let temp = tempfile::tempdir().unwrap();
    let (nodes, _, _) = start_nodes(temp.path(), json!({"cluster": "w5-isolation"}));
    wait_for_ready_ingresses(&nodes);

    let routes = [
        "/r/alpha:alerts",
        "/r/beta:scans",
        "/r/acme:alerts",
        "/r/acme:scans",
    ];
    for route in routes {
        eventually("RouteKey registration", || {
            match push(&nodes[0], route, &[]) {
                Ok((503, _)) | Err(_) => None,
                Ok((status, body)) => {
                    assert_eq!(status, 204, "{route}: {}", String::from_utf8_lossy(&body));
                    Some(())
                }
            }
        });
    }

    let now_ms = i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap();
    let base_ms = now_ms - 120_000;

    // Seed quiet and noisy series across both cross-tenant and same-tenant products.
    for step in 0..3 {
        let ts = base_ms + step * 30_000;
        for (route, metric, prefix, count, val) in [
            ("/r/alpha:alerts", "w5_alert_gauge", "alpha", 24, 2.0),
            ("/r/beta:scans", "w5_noisy_gauge", "beta", 200, 1.0),
            ("/r/acme:alerts", "w5_alert_gauge", "acme_a", 24, 3.0),
            ("/r/acme:scans", "w5_noisy_gauge", "acme_b", 200, 1.0),
        ] {
            let (st, body) = push_series_batch(
                &nodes[step as usize % 3],
                route,
                metric,
                prefix,
                count,
                ts,
                val,
            )
            .unwrap();
            assert_eq!(st, 204, "{route}: {}", String::from_utf8_lossy(&body));
        }
    }

    // Drive concurrent noisy scans + writes on beta:scans and acme:scans while
    // probing quiet alpha:alerts, same-tenant sibling acme:alerts, and /-/ready.
    let stop = Arc::new(AtomicBool::new(false));
    let noisy_scans = Arc::new(AtomicUsize::new(0));
    let mut workers = Vec::new();
    for (idx, route) in ["/r/beta:scans", "/r/acme:scans"].into_iter().enumerate() {
        let addr = nodes[(idx + 1) % 3].external;
        let stop = Arc::clone(&stop);
        let counter = Arc::clone(&noisy_scans);
        let query_time = (base_ms + 60_000) / 1000;
        workers.push(thread::spawn(move || {
            let path = format!(
                "{route}/api/v1/query?query=sum%20by%20(pod)%20(avg_over_time(w5_noisy_gauge%5B5m%5D))&time={query_time}"
            );
            while !stop.load(Ordering::Relaxed) {
                if let Ok((200, _)) = http_get_addr(addr, &path) {
                    counter.fetch_add(1, Ordering::Relaxed);
                }
            }
        }));
    }

    let query_sec = (base_ms + 60_000) / 1000;
    for round in 0..6 {
        let ts = base_ms + 70_000 + round * 1_000;
        // Quiet cross-tenant write + exact query.
        let (st, body) = push_series_batch(
            &nodes[0],
            "/r/alpha:alerts",
            "w5_alert_gauge",
            "alpha",
            24,
            ts,
            2.0,
        )
        .unwrap();
        assert_eq!(st, 204, "alpha write: {}", String::from_utf8_lossy(&body));
        let (st, body) = nodes[0]
            .http(
                "GET",
                &format!(
                    "/r/alpha:alerts/api/v1/query?query=sum(w5_alert_gauge)&time={}",
                    ts / 1000
                ),
                &[],
            )
            .unwrap();
        assert_eq!(st, 200, "alpha query: {}", String::from_utf8_lossy(&body));
        let val: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(val["data"]["result"][0]["value"][1], "48");

        // Quiet same-tenant sibling product write + exact query on shared gateway.
        let (st, body) = push_series_batch(
            &nodes[0],
            "/r/acme:alerts",
            "w5_alert_gauge",
            "acme_a",
            24,
            ts,
            3.0,
        )
        .unwrap();
        assert_eq!(
            st,
            204,
            "acme:alerts write: {}",
            String::from_utf8_lossy(&body)
        );
        let (st, body) = nodes[0]
            .http(
                "GET",
                &format!("/r/acme:alerts/api/v1/query?query=sum(w5_alert_gauge)&time={query_sec}"),
                &[],
            )
            .unwrap();
        assert_eq!(
            st,
            200,
            "acme:alerts query: {}",
            String::from_utf8_lossy(&body)
        );
        let val: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(val["data"]["result"][0]["value"][1], "72");

        // Control-plane readiness stays responsive under load.
        let (st, _) = nodes[0].http("GET", "/-/ready", &[]).unwrap();
        assert_eq!(st, 200);
    }

    stop.store(true, Ordering::Relaxed);
    for worker in workers {
        worker.join().unwrap();
    }
    assert!(
        noisy_scans.load(Ordering::Relaxed) >= 2,
        "noisy wide-scan workers should complete real scans during the probe"
    );

    // Verify every storage node exposes reserved-lane scheduler metrics and
    // executed work across control, replication, WAL decode, and read lanes.
    let mut total_ctrl = 0.0;
    let mut total_repl = 0.0;
    let mut total_wal = 0.0;
    let mut total_read = 0.0;
    for node in &nodes {
        let (st, body) = node.http("GET", "/metrics", &[]).unwrap();
        assert_eq!(st, 200);
        let text = String::from_utf8_lossy(&body);
        assert!(
            metric_value(&text, "hourwing_storage_scheduler_control_reserved_workers")
                .is_some_and(|v| v >= 2.0),
            "missing control reserved workers metric"
        );
        assert!(
            metric_value(
                &text,
                "hourwing_storage_scheduler_replication_reserved_workers"
            )
            .is_some_and(|v| v >= 4.0),
            "missing replication reserved workers metric"
        );
        assert!(
            metric_value(
                &text,
                "hourwing_storage_scheduler_wal_decode_reserved_workers"
            )
            .is_some_and(|v| v >= 2.0),
            "missing wal decode reserved workers metric"
        );
        assert!(
            metric_value(&text, "hourwing_storage_scheduler_read_capacity")
                .is_some_and(|v| v >= 1.0),
            "missing read capacity metric"
        );
        total_ctrl +=
            metric_value(&text, "hourwing_storage_scheduler_control_executed_total").unwrap_or(0.0);
        total_repl += metric_value(
            &text,
            "hourwing_storage_scheduler_replication_executed_total",
        )
        .unwrap_or(0.0);
        total_wal += metric_value(
            &text,
            "hourwing_storage_scheduler_wal_decode_executed_total",
        )
        .unwrap_or(0.0);
        total_read +=
            metric_value(&text, "hourwing_storage_scheduler_read_executed_total").unwrap_or(0.0);
    }
    assert!(total_ctrl > 0.0, "expected control lane executions > 0");
    assert!(total_repl > 0.0, "expected replication lane executions > 0");
    assert!(total_wal > 0.0, "expected wal decode lane executions > 0");
    assert!(total_read > 0.0, "expected read lane executions > 0");
}
