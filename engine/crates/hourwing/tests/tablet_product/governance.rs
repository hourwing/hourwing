// SPDX-License-Identifier: Apache-2.0

use super::*;

#[path = "governance/burst_promotion.rs"]
mod burst_promotion;

#[cfg(all(unix, debug_assertions))]
#[path = "governance/quota_upgrade.rs"]
mod quota_upgrade;

type LabeledSample<'a> = (Vec<(&'a str, String)>, i64, f64);

fn push_labeled(
    node: &Node,
    scope: &str,
    rows: &[LabeledSample<'_>],
) -> std::io::Result<(u16, Vec<u8>)> {
    let mut raw = Vec::new();
    for (labels, timestamp, value) in rows {
        let refs: Vec<(&str, &str)> = labels.iter().map(|(k, v)| (*k, v.as_str())).collect();
        encode_series(
            &mut raw,
            &refs,
            &[Sample {
                timestamp: *timestamp,
                value: *value,
            }],
        );
    }
    node.http(
        "POST",
        &format!("{scope}/api/v1/write"),
        &snappy_compress(&raw),
    )
}

// (quota-rejected primary sub-batches, rejected HTTP writes) for nodes 1, 2 and 3.
type Rejections = [(u64, u64); 3];

fn rejection_counts(nodes: &[Node]) -> Rejections {
    std::array::from_fn(|i| {
        eventually("governance metrics snapshot", || {
            let (status, body) = nodes[i].http("GET", "/metrics", &[]).unwrap();
            assert_eq!(status, 200);
            let text = std::str::from_utf8(&body).unwrap();
            let counter = |prefix: &str| {
                text.lines()
                    .find_map(|line| line.strip_prefix(prefix))
                    .map(|value| value.parse::<u64>().unwrap())
            };
            // The exporter skips the governance block if its try_read fails.
            counter("hourwing_governance_enabled ")?;
            Some((
                counter("hourwing_governance_quota_rejections_total ").unwrap(),
                counter("hourwing_write_rejected ").unwrap(),
            ))
        })
    })
}

fn rejection_delta(nodes: &[Node], before: &mut Rejections) -> Rejections {
    let after = rejection_counts(nodes);
    let delta = std::array::from_fn(|i| (after[i].0 - before[i].0, after[i].1 - before[i].1));
    eprintln!("rejections (primary, ingress): {before:?} -> {after:?}, delta={delta:?}");
    *before = after;
    delta
}

#[test]
fn w8_churn_governance_api_attribution_quota_429_and_isolation() {
    let temp = tempfile::tempdir().unwrap();
    let (nodes, _, _) = start_nodes(
        temp.path(),
        json!({
            "cluster": "w8-governance",
            "cardinality_quotas": {
                "scopes": {
                    "acme:limited-active": {"max_active_series": 5},
                    "acme:limited-rate": {"max_active_series": 200, "new_series_burst": 4, "max_new_series_per_hour": 0}
                }
            }
        }),
    );
    wait_for_ready_ingresses(&nodes);

    let routes = [
        "/r/acme:payments",
        "/r/acme:orders",
        "/r/beta:search",
        "/r/acme:limited-active",
        "/r/acme:limited-rate",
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

    let mut counts = rejection_counts(&nodes);
    // 1. acme:payments — 40 series rotating `pod`, static `env="prod"`, `service="checkout"`.
    let pay_rows: Vec<_> = (0..40)
        .map(|i| {
            (
                vec![
                    ("__name__", "http_requests_total".to_owned()),
                    ("env", "prod".to_owned()),
                    ("pod", format!("checkout-7f9b-{i:03}")),
                    ("service", "checkout".to_owned()),
                ],
                now_ms,
                (i + 1) as f64,
            )
        })
        .collect();
    let (st, body) = push_labeled(&nodes[0], "/r/acme:payments", &pay_rows).unwrap();
    assert_eq!(st, 204, "acme:payments: {}", String::from_utf8_lossy(&body));

    // 2. acme:orders — 20 series co-rotating `pod` and `instance`, static `region="us-east"`.
    let ord_rows: Vec<_> = (0..20)
        .map(|i| {
            (
                vec![
                    ("__name__", "order_latency_seconds".to_owned()),
                    ("instance", format!("10.0.1.{i}:8080")),
                    ("pod", format!("orders-abc-{i:03}")),
                    ("region", "us-east".to_owned()),
                ],
                now_ms,
                (i + 1) as f64,
            )
        })
        .collect();
    let (st, body) = push_labeled(&nodes[1], "/r/acme:orders", &ord_rows).unwrap();
    assert_eq!(st, 204, "acme:orders: {}", String::from_utf8_lossy(&body));

    // 3. beta:search — 10 series rotating `shard`, static `env="prod"`.
    let search_rows: Vec<_> = (0..10)
        .map(|i| {
            (
                vec![
                    ("__name__", "search_queries_total".to_owned()),
                    ("env", "prod".to_owned()),
                    ("shard", format!("s-{i:02}")),
                ],
                now_ms,
                1.0,
            )
        })
        .collect();
    let (st, body) = push_labeled(&nodes[2], "/r/beta:search", &search_rows).unwrap();
    assert_eq!(st, 204, "beta:search: {}", String::from_utf8_lossy(&body));
    assert_eq!(rejection_delta(&nodes, &mut counts), [(0, 0); 3]);

    // W8(a) + W8(c): Global cluster-wide cardinality & churn attribution across all 3 nodes.
    let (st, body) = nodes[0]
        .http("GET", "/api/v1/status/cardinality?window=15m&limit=10", &[])
        .unwrap();
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&body));
    let payload: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(payload["status"], "success");
    let data = &payload["data"];
    assert_eq!(data["enabled"], true);
    assert_eq!(data["partial"], false);
    assert_eq!(data["totals"]["active_series"], 70);
    assert_eq!(data["totals"]["new_series_in_window"], 70);
    assert_eq!(data["totals"]["attributed_new_series"], 70);

    // Top tenants: acme (60), beta (10).
    let tenants = data["top_tenants"].as_array().unwrap();
    assert_eq!(tenants[0]["tenant"], "acme");
    assert_eq!(tenants[0]["active_series"], 60);
    assert_eq!(tenants[0]["new_series"], 60);
    assert_eq!(tenants[1]["tenant"], "beta");
    assert_eq!(tenants[1]["active_series"], 10);

    // Top products: acme:payments (40), acme:orders (20), beta:search (10).
    let products = data["top_products"].as_array().unwrap();
    assert_eq!(products[0]["product"], "acme:payments");
    assert_eq!(products[0]["active_series"], 40);
    assert_eq!(products[1]["product"], "acme:orders");
    assert_eq!(products[1]["active_series"], 20);
    assert_eq!(products[2]["product"], "beta:search");
    assert_eq!(products[2]["active_series"], 10);

    // Churn attribution isolates changing labels (`pod`, `instance`, `shard`) and assigns 0 to static `env`/`service`/`region`.
    let attr_labels = data["churn_attribution"]["by_label"].as_array().unwrap();
    let label_names: Vec<&str> = attr_labels
        .iter()
        .map(|e| e["label"].as_str().unwrap())
        .collect();
    assert_eq!(label_names[0], "pod", "{attr_labels:?}");
    assert!(label_names.contains(&"instance"), "{attr_labels:?}");
    assert!(label_names.contains(&"shard"), "{attr_labels:?}");
    for static_lbl in ["env", "service", "region"] {
        assert!(
            !label_names.contains(&static_lbl),
            "static label {static_lbl} must not be attributed churn: {attr_labels:?}"
        );
    }

    // Tenant isolation: `/r/beta:search/api/v1/status/cardinality` sees ONLY beta:search (10 series) and zero acme data.
    let (st, scoped_body) = nodes[1]
        .http(
            "GET",
            "/r/beta:search/api/v1/status/cardinality?window=15m",
            &[],
        )
        .unwrap();
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&scoped_body));
    let scoped_text = String::from_utf8_lossy(&scoped_body);
    assert!(
        !scoped_text.contains("acme"),
        "cross-tenant leak: {scoped_text}"
    );
    assert!(
        !scoped_text.contains("http_requests_total"),
        "cross-tenant leak: {scoped_text}"
    );
    let scoped_json: Value = serde_json::from_slice(&scoped_body).unwrap();
    assert_eq!(scoped_json["data"]["totals"]["active_series"], 10);
    assert_eq!(
        scoped_json["data"]["top_products"][0]["product"],
        "beta:search"
    );
    assert_eq!(
        scoped_json["data"]["churn_attribution"]["by_label"][0]["label"],
        "shard"
    );

    // W8(b): Per-product active_series quota HTTP 429 explains which quota tripped + top contributors.
    let over_active: Vec<_> = (0..12)
        .map(|i| {
            (
                vec![
                    ("__name__", "checkout_errors_total".to_owned()),
                    ("env", "prod".to_owned()),
                    ("pod", format!("err-pod-{i:02}")),
                ],
                now_ms,
                1.0,
            )
        })
        .collect();
    let (st, body) = push_labeled(&nodes[0], "/r/acme:limited-active", &over_active).unwrap();
    let msg = String::from_utf8_lossy(&body);
    assert_eq!(st, 429, "{msg}");
    assert!(msg.contains("active_series"), "{msg}");
    assert!(msg.contains("max_active_series=5"), "{msg}");
    assert!(msg.contains("acme:limited-active"), "{msg}");
    assert!(msg.contains("checkout_errors_total"), "{msg}");
    assert!(msg.contains("pod("), "{msg}");
    assert!(
        !msg.contains("env("),
        "static label should not be flagged as changing: {msg}"
    );

    let active = rejection_delta(&nodes, &mut counts);

    // W8(b): Per-product new_series_rate quota HTTP 429 explains burst/hourly limit + top contributors.
    let over_rate: Vec<_> = (0..12)
        .map(|i| {
            (
                vec![
                    ("__name__", "burst_churn_total".to_owned()),
                    ("env", "prod".to_owned()),
                    ("instance", format!("10.9.0.{i}:9100")),
                ],
                now_ms,
                1.0,
            )
        })
        .collect();
    let (st, body) = push_labeled(&nodes[2], "/r/acme:limited-rate", &over_rate).unwrap();
    let msg = String::from_utf8_lossy(&body);
    assert_eq!(st, 429, "{msg}");
    assert!(msg.contains("new_series_rate"), "{msg}");
    assert!(msg.contains("new_series_burst=4"), "{msg}");
    assert!(msg.contains("acme:limited-rate"), "{msg}");
    assert!(msg.contains("burst_churn_total"), "{msg}");
    assert!(msg.contains("instance("), "{msg}");
    let rate = rejection_delta(&nodes, &mut counts);
    // Scope 5 exceeds the active limit on tablets 13, 16 and 32 (2, 6 and 4 rows).
    // Scope 6 exceeds the burst on tablets 4, 8, 13 and 24 (2, 3, 3 and 4 rows).
    assert_eq!(
        [active, rate],
        [[(2, 1), (1, 0), (0, 0)], [(2, 0), (1, 0), (1, 1)]]
    );

    // Verify /metrics exposes governance gauges/counters cleanly without tenant label leaks.
    let (st, metrics_body) = nodes[0].http("GET", "/metrics", &[]).unwrap();
    assert_eq!(st, 200);
    let metrics_text = String::from_utf8_lossy(&metrics_body);
    assert!(
        metrics_text.contains("hourwing_governance_enabled 1"),
        "{metrics_text}"
    );
    assert!(
        metrics_text.contains("hourwing_governance_tracked_schemas "),
        "{metrics_text}"
    );
    assert!(
        metrics_text.contains("hourwing_governance_sketch_bytes "),
        "{metrics_text}"
    );
    assert!(
        !metrics_text.contains("acme:payments"),
        "tenant label leak in /metrics"
    );
}

fn request_with_headers(
    node: &Node,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &[u8],
) -> std::io::Result<(u16, Vec<u8>)> {
    let mut stream = TcpStream::connect_timeout(&node.external, Duration::from_millis(300))?;
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    stream.set_write_timeout(Some(Duration::from_secs(5)))?;
    write!(stream, "{method} {path} HTTP/1.1\r\nHost: localhost\r\n")?;
    for &(name, value) in headers {
        write!(stream, "{name}: {value}\r\n")?;
    }
    write!(
        stream,
        "Connection: close\r\nContent-Encoding: snappy\r\nContent-Type: application/x-protobuf\r\nContent-Length: {}\r\n\r\n",
        body.len()
    )?;
    stream.write_all(body)?;
    let mut out = Vec::new();
    stream.read_to_end(&mut out)?;
    let sep = out
        .windows(4)
        .position(|x| x == b"\r\n\r\n")
        .expect("HTTP headers");
    let header = std::str::from_utf8(&out[..sep]).unwrap();
    let status = header.split_whitespace().nth(1).unwrap().parse().unwrap();
    Ok((status, out[sep + 4..].to_vec()))
}

fn push_labeled_with_token(
    node: &Node,
    scope: &str,
    rows: &[LabeledSample<'_>],
    token: Option<&str>,
) -> std::io::Result<(u16, Vec<u8>)> {
    let mut raw = Vec::new();
    for (labels, timestamp, value) in rows {
        let refs: Vec<(&str, &str)> = labels.iter().map(|(k, v)| (*k, v.as_str())).collect();
        encode_series(
            &mut raw,
            &refs,
            &[Sample {
                timestamp: *timestamp,
                value: *value,
            }],
        );
    }
    node.request(
        "POST",
        &format!("{scope}/api/v1/write"),
        &snappy_compress(&raw),
        token,
    )
}

#[test]
fn w8_s7_cardinality_status_route_header_isolation_relaxed_and_strict() {
    let now_ms = i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap();

    // Part A: Relaxed mode — headers must scope cardinality status and never fall back to global.
    {
        let temp = tempfile::tempdir().unwrap();
        let (nodes, _, _) = start_nodes(temp.path(), json!({"cluster": "w8-s7-relaxed"}));
        wait_for_ready_ingresses(&nodes);

        for route in ["/r/acme:payments", "/r/beta:search"] {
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

        let acme_rows: Vec<_> = (0..20)
            .map(|i| {
                (
                    vec![
                        ("__name__", "http_requests_total".to_owned()),
                        ("pod", format!("pay-{i:02}")),
                    ],
                    now_ms,
                    1.0,
                )
            })
            .collect();
        assert_eq!(
            push_labeled(&nodes[0], "/r/acme:payments", &acme_rows)
                .unwrap()
                .0,
            204
        );

        let beta_rows: Vec<_> = (0..10)
            .map(|i| {
                (
                    vec![
                        ("__name__", "search_queries_total".to_owned()),
                        ("shard", format!("s-{i:02}")),
                    ],
                    now_ms,
                    1.0,
                )
            })
            .collect();
        assert_eq!(
            push_labeled(&nodes[1], "/r/beta:search", &beta_rows)
                .unwrap()
                .0,
            204
        );

        // Single header: X-Scope-OrgID
        let (st, body) = request_with_headers(
            &nodes[0],
            "GET",
            "/api/v1/status/cardinality?window=15m",
            &[("X-Scope-OrgID", "beta:search")],
            &[],
        )
        .unwrap();
        assert_eq!(st, 200, "{}", String::from_utf8_lossy(&body));
        let text = String::from_utf8_lossy(&body);
        assert!(!text.contains("acme"), "X-Scope-OrgID leaked acme: {text}");
        assert!(
            !text.contains("http_requests_total"),
            "X-Scope-OrgID leaked metric: {text}"
        );
        let parsed: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(parsed["data"]["totals"]["active_series"], 10);

        // Single header: X-Hourwing-Route-Key
        let (st, body) = request_with_headers(
            &nodes[1],
            "GET",
            "/api/v1/status/cardinality?window=15m",
            &[("X-Hourwing-Route-Key", "beta:search")],
            &[],
        )
        .unwrap();
        assert_eq!(st, 200, "{}", String::from_utf8_lossy(&body));
        let text = String::from_utf8_lossy(&body);
        assert!(
            !text.contains("acme"),
            "X-Hourwing-Route-Key leaked acme: {text}"
        );
        let parsed: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(parsed["data"]["totals"]["active_series"], 10);

        // Identical duplicate headers (case-insensitive)
        let (st, body) = request_with_headers(
            &nodes[2],
            "GET",
            "/api/v1/status/cardinality?window=15m",
            &[
                ("x-scope-orgid", "beta:search"),
                ("X-Hourwing-Route-Key", "beta:search"),
            ],
            &[],
        )
        .unwrap();
        assert_eq!(st, 200, "{}", String::from_utf8_lossy(&body));
        let parsed: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(parsed["data"]["totals"]["active_series"], 10);

        // Conflicting headers -> 400 Bad Request, never fallback to global
        let (st, body) = request_with_headers(
            &nodes[0],
            "GET",
            "/api/v1/status/cardinality?window=15m",
            &[
                ("X-Scope-OrgID", "beta:search"),
                ("X-Hourwing-Route-Key", "acme:payments"),
            ],
            &[],
        )
        .unwrap();
        assert_eq!(st, 400, "{}", String::from_utf8_lossy(&body));
        assert!(!String::from_utf8_lossy(&body).contains("http_requests_total"));

        // Empty / whitespace headers -> 400 Bad Request
        for hdr in [("X-Scope-OrgID", "   "), ("X-Hourwing-Route-Key", "")] {
            let (st, body) = request_with_headers(
                &nodes[0],
                "GET",
                "/api/v1/status/cardinality?window=15m",
                &[hdr],
                &[],
            )
            .unwrap();
            assert_eq!(st, 400, "{hdr:?}: {}", String::from_utf8_lossy(&body));
        }

        // Reserved route key header -> 400 Bad Request
        let (st, body) = request_with_headers(
            &nodes[0],
            "GET",
            "/api/v1/status/cardinality?window=15m",
            &[("X-Scope-OrgID", "default")],
            &[],
        )
        .unwrap();
        assert_eq!(st, 400, "{}", String::from_utf8_lossy(&body));

        // Unknown tenant via header -> 200 empty scope, zero leaks
        let (st, body) = request_with_headers(
            &nodes[0],
            "GET",
            "/api/v1/status/cardinality?window=15m",
            &[("X-Scope-OrgID", "ghost:missing")],
            &[],
        )
        .unwrap();
        assert_eq!(st, 200, "{}", String::from_utf8_lossy(&body));
        let text = String::from_utf8_lossy(&body);
        assert!(
            !text.contains("acme") && !text.contains("beta:search"),
            "{text}"
        );
        let parsed: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(parsed["data"]["totals"]["active_series"], 0);

        // Path + matching header -> 200 scoped; path + conflicting header -> 400
        let (st, body) = request_with_headers(
            &nodes[0],
            "GET",
            "/r/beta:search/api/v1/status/cardinality?window=15m",
            &[("X-Scope-OrgID", "beta:search")],
            &[],
        )
        .unwrap();
        assert_eq!(st, 200, "{}", String::from_utf8_lossy(&body));
        let parsed: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(parsed["data"]["totals"]["active_series"], 10);

        let (st, _) = request_with_headers(
            &nodes[0],
            "GET",
            "/r/beta:search/api/v1/status/cardinality?window=15m",
            &[("X-Scope-OrgID", "acme:payments")],
            &[],
        )
        .unwrap();
        assert_eq!(st, 400);

        // Unrouted global view in relaxed mode still sees all 30 series.
        let (st, body) = nodes[0]
            .http("GET", "/api/v1/status/cardinality?window=15m", &[])
            .unwrap();
        assert_eq!(st, 200, "{}", String::from_utf8_lossy(&body));
        let parsed: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(parsed["data"]["totals"]["active_series"], 30);
    }

    // Part B: Strict mode — header-routed tenants use read authorization, unrouted requires admin.
    {
        let temp = tempfile::tempdir().unwrap();
        let credentials = json!([
            {"bearer":"test-acme","principal":"acme","grants":[{"route":"acme:*","access":"read_write"}]},
            {"bearer":"test-beta","principal":"beta","grants":[{"route":"beta:search","access":"read_write"}]},
            {"bearer":"test-ops","principal":"ops","grants":[{"route":"*","access":"read"}]}
        ]);
        fs::write(temp.path().join("tokens.json"), credentials.to_string()).unwrap();
        let (nodes, _, _) = start_nodes(
            temp.path(),
            json!({
                "cluster": "w8-s7-strict",
                "require_route_key": true,
                "auth_tokens_file": "tokens.json"
            }),
        );
        eventually("strict cluster ready", || {
            nodes
                .iter()
                .all(|n| n.http("GET", "/-/ready", &[]).is_ok_and(|r| r.0 == 200))
                .then_some(())
        });

        let acme_rows: Vec<_> = (0..10)
            .map(|i| {
                (
                    vec![
                        ("__name__", "strict_pay_total".to_owned()),
                        ("pod", format!("p-{i:02}")),
                    ],
                    now_ms,
                    1.0,
                )
            })
            .collect();
        eventually("strict acme write", || {
            match push_labeled_with_token(
                &nodes[0],
                "/r/acme:payments",
                &acme_rows,
                Some("test-acme"),
            ) {
                Ok((503, _)) | Err(_) => None,
                Ok((204, _)) => Some(()),
                Ok((code, body)) => panic!("unexpected {code}: {}", String::from_utf8_lossy(&body)),
            }
        });

        let beta_rows: Vec<_> = (0..5)
            .map(|i| {
                (
                    vec![
                        ("__name__", "strict_search_total".to_owned()),
                        ("shard", format!("s-{i:02}")),
                    ],
                    now_ms,
                    1.0,
                )
            })
            .collect();
        eventually("strict beta write", || {
            match push_labeled_with_token(
                &nodes[1],
                "/r/beta:search",
                &beta_rows,
                Some("test-beta"),
            ) {
                Ok((503, _)) | Err(_) => None,
                Ok((204, _)) => Some(()),
                Ok((code, body)) => panic!("unexpected {code}: {}", String::from_utf8_lossy(&body)),
            }
        });

        // Unrouted without token -> 401; with non-admin -> 403; with admin -> 200 global.
        assert_eq!(
            nodes[0]
                .request("GET", "/api/v1/status/cardinality?window=15m", &[], None)
                .unwrap()
                .0,
            401
        );
        assert_eq!(
            nodes[0]
                .request(
                    "GET",
                    "/api/v1/status/cardinality?window=15m",
                    &[],
                    Some("test-beta")
                )
                .unwrap()
                .0,
            403
        );
        let (st, body) = nodes[0]
            .request(
                "GET",
                "/api/v1/status/cardinality?window=15m",
                &[],
                Some("test-ops"),
            )
            .unwrap();
        assert_eq!(st, 200, "{}", String::from_utf8_lossy(&body));
        let parsed: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(parsed["data"]["totals"]["active_series"], 15);

        // Tenant token + X-Scope-OrgID or X-Hourwing-Route-Key -> 200 scoped to beta:search only.
        for hdr_name in ["X-Scope-OrgID", "X-Hourwing-Route-Key"] {
            let (st, body) = request_with_headers(
                &nodes[0],
                "GET",
                "/api/v1/status/cardinality?window=15m",
                &[
                    ("Authorization", "Bearer test-beta"),
                    (hdr_name, "beta:search"),
                ],
                &[],
            )
            .unwrap();
            assert_eq!(st, 200, "{hdr_name}: {}", String::from_utf8_lossy(&body));
            let text = String::from_utf8_lossy(&body);
            assert!(!text.contains("acme"), "{hdr_name} leaked acme: {text}");
            let parsed: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(parsed["data"]["totals"]["active_series"], 5);
        }

        // Tenant token requesting another tenant via header -> 403.
        let (st, _) = request_with_headers(
            &nodes[0],
            "GET",
            "/api/v1/status/cardinality?window=15m",
            &[
                ("Authorization", "Bearer test-beta"),
                ("X-Scope-OrgID", "acme:payments"),
            ],
            &[],
        )
        .unwrap();
        assert_eq!(st, 403);

        // Missing token with header in strict mode -> 401.
        let (st, _) = request_with_headers(
            &nodes[0],
            "GET",
            "/api/v1/status/cardinality?window=15m",
            &[("X-Scope-OrgID", "beta:search")],
            &[],
        )
        .unwrap();
        assert_eq!(st, 401);

        // Admin token WITH tenant header -> strictly scoped to beta:search, NOT global!
        let (st, body) = request_with_headers(
            &nodes[0],
            "GET",
            "/api/v1/status/cardinality?window=15m",
            &[
                ("Authorization", "Bearer test-ops"),
                ("X-Scope-OrgID", "beta:search"),
            ],
            &[],
        )
        .unwrap();
        assert_eq!(st, 200, "{}", String::from_utf8_lossy(&body));
        let text = String::from_utf8_lossy(&body);
        assert!(
            !text.contains("acme"),
            "admin + tenant header leaked acme: {text}"
        );
        let parsed: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(parsed["data"]["totals"]["active_series"], 5);

        // Admin token + unknown tenant header -> 200 empty scope.
        let (st, body) = request_with_headers(
            &nodes[0],
            "GET",
            "/api/v1/status/cardinality?window=15m",
            &[
                ("Authorization", "Bearer test-ops"),
                ("X-Scope-OrgID", "beta:unknown"),
            ],
            &[],
        )
        .unwrap();
        assert_eq!(st, 200, "{}", String::from_utf8_lossy(&body));
        let parsed: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(parsed["data"]["totals"]["active_series"], 0);

        // Admin token + conflicting / empty headers -> 400.
        let (st, _) = request_with_headers(
            &nodes[0],
            "GET",
            "/api/v1/status/cardinality?window=15m",
            &[
                ("Authorization", "Bearer test-ops"),
                ("X-Scope-OrgID", "beta:search"),
                ("X-Hourwing-Route-Key", "acme:payments"),
            ],
            &[],
        )
        .unwrap();
        assert_eq!(st, 400);

        let (st, _) = request_with_headers(
            &nodes[0],
            "GET",
            "/api/v1/status/cardinality?window=15m",
            &[
                ("Authorization", "Bearer test-ops"),
                ("X-Scope-OrgID", "   "),
            ],
            &[],
        )
        .unwrap();
        assert_eq!(st, 400);
    }
}

#[test]
fn w8_s5_tenant_view_hides_global_internals_and_node_failure_classifies_partial() {
    let temp = tempfile::tempdir().unwrap();
    let (mut nodes, _, _) = start_nodes(temp.path(), json!({"cluster": "w8-s5-partial"}));
    wait_for_ready_ingresses(&nodes);

    for route in ["/r/acme:payments", "/r/beta:search"] {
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
    let rows: Vec<_> = (0..5)
        .map(|i| {
            (
                vec![
                    ("__name__", "s5_requests_total".to_owned()),
                    ("pod", format!("p-{i}")),
                ],
                now_ms,
                1.0,
            )
        })
        .collect();
    assert_eq!(
        push_labeled(&nodes[0], "/r/acme:payments", &rows)
            .unwrap()
            .0,
        204
    );
    assert_eq!(
        push_labeled(&nodes[1], "/r/beta:search", &rows).unwrap().0,
        204
    );

    // Global diagnostic view includes node-global tracked_schemas and sketch_bytes.
    let (st, global_body) = nodes[0]
        .http("GET", "/api/v1/status/cardinality?window=15m", &[])
        .unwrap();
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&global_body));
    let global_json: Value = serde_json::from_slice(&global_body).unwrap();
    assert!(global_json["data"]["totals"]
        .get("tracked_schemas")
        .is_some());
    assert!(global_json["data"]["totals"].get("sketch_bytes").is_some());

    // Tenant-scoped view (both URL prefix and header) MUST hide global tracked_schemas & sketch_bytes.
    for (path, hdrs) in [
        (
            "/r/beta:search/api/v1/status/cardinality?window=15m",
            vec![],
        ),
        (
            "/api/v1/status/cardinality?window=15m",
            vec![("X-Scope-OrgID", "beta:search")],
        ),
    ] {
        let (st, scoped_body) = request_with_headers(&nodes[0], "GET", path, &hdrs, &[]).unwrap();
        assert_eq!(st, 200, "{}", String::from_utf8_lossy(&scoped_body));
        let scoped_json: Value = serde_json::from_slice(&scoped_body).unwrap();
        let totals = &scoped_json["data"]["totals"];
        assert!(
            totals.get("tracked_schemas").is_none(),
            "tenant view leaked global tracked_schemas: {totals}"
        );
        assert!(
            totals.get("sketch_bytes").is_none(),
            "tenant view leaked global sketch_bytes: {totals}"
        );
    }

    // Kill node 2: collector must mark partial=true and emit tenant-safe failure_reasons without node IDs.
    nodes[2].kill();
    let (st, partial_body) = nodes[0]
        .http("GET", "/api/v1/status/cardinality?window=15m", &[])
        .unwrap();
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&partial_body));
    let partial_json: Value = serde_json::from_slice(&partial_body).unwrap();
    assert_eq!(partial_json["data"]["partial"], true);
    let reasons = partial_json["data"]["failure_reasons"]
        .as_object()
        .expect("failure_reasons map must be present on partial failure");
    let total_failed: u64 = reasons.values().filter_map(Value::as_u64).sum();
    assert!(
        total_failed >= 1,
        "expected >=1 categorized peer failure: {reasons:?}"
    );
    assert!(
        !reasons.contains_key("unsupported"),
        "dead peer must not be misclassified as unsupported: {reasons:?}"
    );
}

#[test]
fn w8_s4_rpc34_exposes_coverage_fields_and_never_leaks_label_values() {
    let temp = tempfile::tempdir().unwrap();
    let (nodes, _, _) = start_nodes(temp.path(), json!({"cluster": "w8-s4-coverage"}));
    wait_for_ready_ingresses(&nodes);

    eventually("RouteKey registration", || {
        match push(&nodes[0], "/r/acme:payments", &[]) {
            Ok((503, _)) | Err(_) => None,
            Ok((status, body)) => {
                assert_eq!(status, 204, "{}", String::from_utf8_lossy(&body));
                Some(())
            }
        }
    });

    let now_ms = i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap();
    let rows: Vec<_> = (0..12)
        .map(|i| {
            (
                vec![
                    ("__name__", "s4_requests_total".to_owned()),
                    ("env", "prod".to_owned()),
                    ("pod", format!("secret-pod-val-{i:03}")),
                ],
                now_ms,
                1.0,
            )
        })
        .collect();
    assert_eq!(
        push_labeled(&nodes[0], "/r/acme:payments", &rows)
            .unwrap()
            .0,
        204
    );

    let (st, body) = nodes[0]
        .http("GET", "/api/v1/status/cardinality?window=15m&limit=10", &[])
        .unwrap();
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&body));
    let body_text = String::from_utf8_lossy(&body);
    assert!(
        !body_text.contains("secret-pod-val-"),
        "HTTP cardinality status must NEVER expose raw label values: {body_text}"
    );
    let payload: Value = serde_json::from_slice(&body).unwrap();
    let cov = payload["data"]["coverage"]
        .as_object()
        .expect("S4 coverage object must be present in /api/v1/status/cardinality");
    assert_eq!(cov["requested_window_seconds"], 900);
    let bucket_start = cov["bucket_start_ms"].as_i64().unwrap();
    let effective_start = cov["effective_start_ms"].as_i64().unwrap();
    let as_of = cov["as_of_ms"].as_i64().unwrap();
    let covered_secs = cov["covered_seconds"].as_u64().unwrap();
    let ratio = cov["coverage_ratio"].as_f64().unwrap();
    assert_eq!(bucket_start.rem_euclid(60_000), 0);
    assert!(effective_start >= bucket_start);
    assert!(as_of >= effective_start);
    assert!((0.0..=1.0).contains(&ratio), "ratio={ratio}");
    // Freshly booted cluster cannot have full 15m (900s) coverage yet!
    assert!(covered_secs < 900, "covered_secs={covered_secs}");
    assert_eq!(cov["window_complete"], false);
    assert!(cov.contains_key("continuous_since_ms"));
    assert!(cov.contains_key("baseline_complete"));
}

#[test]
fn w8_s12_cluster_wide_product_and_namespace_hard_ceiling_concurrent_barrier() {
    use std::collections::BTreeSet;
    use std::sync::{Arc, Barrier, Mutex};

    let temp = tempfile::tempdir().unwrap();
    let (nodes, _, _) = start_nodes(
        temp.path(),
        json!({
            "cluster": "w8-s12-hard-ceiling",
            "cardinality_quotas": {
                "scopes": {
                    "acme:hard-cap": {
                        "max_active_series": 50,
                        "new_series_burst": 40,
                        "max_new_series_per_hour": 0
                    }
                },
                "tenants": {
                    "nslim": {
                        "max_active_series": 50,
                        "new_series_burst": 40,
                        "max_new_series_per_hour": 0
                    }
                }
            }
        }),
    );
    wait_for_ready_ingresses(&nodes);

    for route in ["/r/acme:hard-cap", "/r/nslim:prod-a", "/r/nslim:prod-b"] {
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

    // 1. Concurrent 3-node barrier on product `acme:hard-cap` (L=50, B=40, R=0):
    //    3 threads push single-series writes simultaneously across all 3 primaries.
    let confirmed_product = Arc::new(Mutex::new(BTreeSet::<String>::new()));
    let rejected_product = Arc::new(Mutex::new(Vec::<String>::new()));
    let barrier = Arc::new(Barrier::new(3));
    std::thread::scope(|s| {
        for (idx, node) in nodes.iter().enumerate() {
            let confirmed = confirmed_product.clone();
            let rejected = rejected_product.clone();
            let b = barrier.clone();
            s.spawn(move || {
                b.wait();
                for seq in 0..30usize {
                    let pod = format!("p{idx}-s{seq:02}");
                    let row = vec![(
                        vec![
                            ("__name__", "hard_cap_metric".to_owned()),
                            ("env", "prod".to_owned()),
                            ("pod", pod.clone()),
                        ],
                        now_ms,
                        1.0,
                    )];
                    match push_labeled(node, "/r/acme:hard-cap", &row) {
                        Ok((204, _)) => {
                            confirmed.lock().unwrap().insert(pod);
                        }
                        Ok((429, body)) => {
                            rejected
                                .lock()
                                .unwrap()
                                .push(String::from_utf8_lossy(&body).into_owned());
                        }
                        Ok((st, body)) => {
                            panic!(
                                "unexpected status {st} on hard-cap write: {}",
                                String::from_utf8_lossy(&body)
                            );
                        }
                        Err(e) => panic!("write error: {e}"),
                    }
                }
            });
        }
    });

    let prod_ok = confirmed_product.lock().unwrap().len();
    let prod_rej = rejected_product.lock().unwrap().len();
    assert!(
        prod_ok > 0 && prod_ok <= 40,
        "cluster-wide product burst B=40 must admit >0 and <=40 across all 3 primaries: ok={prod_ok}, rej={prod_rej}"
    );
    assert!(
        prod_rej > 0,
        "expected excess writes beyond cluster burst B=40 to return 429"
    );

    // 2. Concurrent 3-node barrier on tenant namespace `nslim` (L=50, B=40, R=0)
    //    shared by two sibling products `nslim:prod-a` and `nslim:prod-b`.
    let confirmed_ns = Arc::new(Mutex::new(BTreeSet::<String>::new()));
    let leaked_sibling = Arc::new(Mutex::new(false));
    let barrier2 = Arc::new(Barrier::new(3));
    std::thread::scope(|s| {
        for (idx, node) in nodes.iter().enumerate() {
            let confirmed = confirmed_ns.clone();
            let leaked = leaked_sibling.clone();
            let b = barrier2.clone();
            s.spawn(move || {
                b.wait();
                for seq in 0..30usize {
                    let is_a = (idx + seq) % 2 == 0;
                    let route = if is_a {
                        "/r/nslim:prod-a"
                    } else {
                        "/r/nslim:prod-b"
                    };
                    let tag = format!("{}-{idx}-{seq:02}", if is_a { "a" } else { "b" });
                    let row = vec![(
                        vec![
                            ("__name__", "ns_cap_metric".to_owned()),
                            ("pod", tag.clone()),
                        ],
                        now_ms,
                        1.0,
                    )];
                    match push_labeled(node, route, &row) {
                        Ok((204, _)) => {
                            confirmed.lock().unwrap().insert(tag);
                        }
                        Ok((429, body)) => {
                            let msg = String::from_utf8_lossy(&body);
                            let forbidden_sib = if is_a { "prod-b" } else { "prod-a" };
                            if msg.contains(forbidden_sib) {
                                *leaked.lock().unwrap() = true;
                            }
                        }
                        Ok((st, body)) => {
                            panic!(
                                "unexpected status {st} on namespace write: {}",
                                String::from_utf8_lossy(&body)
                            );
                        }
                        Err(e) => panic!("write error: {e}"),
                    }
                }
            });
        }
    });

    let ns_ok = confirmed_ns.lock().unwrap().len();
    assert!(
        ns_ok > 0 && ns_ok <= 40,
        "cluster-wide namespace burst B=40 must bind prod-a + prod-b combined across 3 primaries: ok={ns_ok}"
    );
    assert!(
        !*leaked_sibling.lock().unwrap(),
        "namespace 429 explanation must NEVER leak sibling product names"
    );

    // 3. Independent ground-truth reconciliation via `/api/v1/status/cardinality`.
    let (st, body) = nodes[0]
        .http("GET", "/api/v1/status/cardinality?window=15m&limit=20", &[])
        .unwrap();
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&body));
    let payload: Value = serde_json::from_slice(&body).unwrap();
    let data = &payload["data"];
    assert_eq!(data["partial"], false);
    let products = data["top_products"].as_array().unwrap();
    let hard_cap_active = products
        .iter()
        .find(|p| p["product"] == "acme:hard-cap")
        .and_then(|p| p["active_series"].as_u64())
        .unwrap_or(0) as usize;
    assert_eq!(
        hard_cap_active, prod_ok,
        "independent client truth must match cluster-wide active count for acme:hard-cap"
    );
    let tenants = data["top_tenants"].as_array().unwrap();
    let nslim_active = tenants
        .iter()
        .find(|t| t["tenant"] == "nslim")
        .and_then(|t| t["active_series"].as_u64())
        .unwrap_or(0) as usize;
    assert_eq!(
        nslim_active, ns_ok,
        "independent client truth must match cluster-wide active count for tenant nslim"
    );
    assert!(hard_cap_active <= 50 && nslim_active <= 50);
}

#[test]
fn w8_rc6_fix_rate_top_n_429_confirmed_shares_and_coverage_status() {
    let temp = tempfile::tempdir().unwrap();
    let (nodes, _, _) = start_storage_cluster(
        temp.path(),
        json!({
            "cluster": "w8-rc6-fix",
            "route_key_shared_k": {
                "q:check": 1,
                "q:control": 1,
                "old:stable": 1,
                "new:hot": 1
            },
            "cardinality_quotas": {
                "scopes": {
                    "q:check": {
                        "max_active_series": 12,
                        "new_series_burst": 1000,
                        "max_new_series_per_hour": 1000
                    },
                    "q:control": {
                        "max_active_series": 12,
                        "new_series_burst": 1000,
                        "max_new_series_per_hour": 1000
                    }
                }
            }
        }),
        3,
        16,
    );
    wait_for_ready_ingresses(&nodes);

    for route in ["/r/q:check", "/r/q:control", "/r/old:stable", "/r/new:hot"] {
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

    // W8(b) reverse-control 10:2 vs 2:10 on single-shard scopes: confirmed-only 429 shares must
    // swap 83.33% and 16.67%, exclude constant env, and never mix the rejected 13th series.
    for (route, pay_n, task_n, hi_lbl, lo_lbl, hi_m, lo_m) in [
        (
            "/r/q:check",
            10usize,
            2usize,
            "pod",
            "instance",
            "pay",
            "task",
        ),
        (
            "/r/q:control",
            2usize,
            10usize,
            "instance",
            "pod",
            "task",
            "pay",
        ),
    ] {
        let mut rows = Vec::new();
        for i in 0..pay_n {
            rows.push((
                vec![
                    ("__name__", "pay".to_owned()),
                    ("pod", i.to_string()),
                    ("env", "prod".to_owned()),
                ],
                now_ms,
                1.0,
            ));
        }
        for i in 0..task_n {
            rows.push((
                vec![
                    ("__name__", "task".to_owned()),
                    ("instance", i.to_string()),
                    ("env", "prod".to_owned()),
                ],
                now_ms,
                1.0,
            ));
        }
        let (st, body) = push_labeled(&nodes[0], route, &rows).unwrap();
        assert_eq!(st, 204, "{route}: {}", String::from_utf8_lossy(&body));

        let extra = vec![(
            vec![
                ("__name__", "pay".to_owned()),
                ("pod", pay_n.to_string()),
                ("env", "prod".to_owned()),
            ],
            now_ms,
            1.0,
        )];
        let (st429, body429) = push_labeled(&nodes[2], route, &extra).unwrap();
        let msg = String::from_utf8_lossy(&body429);
        assert_eq!(st429, 429, "{route}: {msg}");
        assert!(
            msg.contains(&format!("top_metrics=[{hi_m}(10), {lo_m}(2)]")),
            "{route}: {msg}"
        );
        assert!(
            msg.contains(&format!("{hi_lbl}(10 vals, 10/12 = 83.33%")),
            "{route}: {msg}"
        );
        assert!(
            msg.contains(&format!("{lo_lbl}(2 vals, 2/12 = 16.67%")),
            "{route}: {msg}"
        );
        assert!(!msg.contains("50.0%"), "{route}: {msg}");
        assert!(!msg.contains("env("), "{route}: {msg}");
    }

    // W8(a) independent rate Top-N + sort=new_series_rate + invalid sort 400 + coverage_status.
    let (st, body) = nodes[1]
        .http(
            "GET",
            "/api/v1/status/cardinality?window=5m&limit=1&sort=new_series_rate",
            &[],
        )
        .unwrap();
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&body));
    let payload: Value = serde_json::from_slice(&body).unwrap();
    let data = &payload["data"];
    assert_eq!(data["sort"], "new_series_rate");
    assert_eq!(data["top_tenants_by_rate"][0]["tenant"], "q");
    assert_eq!(data["top_tenants"][0]["tenant"], "q");
    assert_eq!(data["top_products_by_rate"].as_array().unwrap().len(), 1);
    assert_eq!(data["top_metrics_by_rate"].as_array().unwrap().len(), 1);
    assert_eq!(data["top_labels_by_rate"].as_array().unwrap().len(), 1);

    // Freshly booted cluster on 5m window MUST report real history_gap (NOT force complete).
    let cov = &data["coverage"];
    assert_eq!(cov["window_complete"], false);
    assert_eq!(cov["history_complete"], false);
    assert_eq!(cov["coverage_status"], "history_gap");

    // Invalid sort parameter returns HTTP 400 bad_data.
    let (st_bad, _) = nodes[0]
        .http(
            "GET",
            "/api/v1/status/cardinality?window=5m&sort=invalid",
            &[],
        )
        .unwrap();
    assert_eq!(st_bad, 400);
}

#[test]
fn w8_b_429_declares_rejecting_storage_node_scope_even_when_forwarded() {
    let temp = tempfile::tempdir().unwrap();
    let (nodes, _, _) = start_storage_cluster(
        temp.path(),
        json!({
            "cluster": "w8-429-local-scope",
            "route_key_shared_k": {
                "q:loc": 1
            },
            "cardinality_quotas": {
                "scopes": {
                    "q:loc": {
                        "max_active_series": 2,
                        "new_series_burst": 100,
                        "max_new_series_per_hour": 100
                    }
                }
            }
        }),
        3,
        16,
    );
    wait_for_ready_ingresses(&nodes);
    eventually("RouteKey registration", || {
        match push(&nodes[0], "/r/q:loc", &[]) {
            Ok((503, _)) | Err(_) => None,
            Ok((status, body)) => {
                assert_eq!(status, 204, "{}", String::from_utf8_lossy(&body));
                Some(())
            }
        }
    });

    let now_ms = i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap();
    let base = vec![
        (
            vec![
                ("__name__", "traffic".to_owned()),
                ("pod", "p0".to_owned()),
                ("env", "fixed".to_owned()),
            ],
            now_ms,
            1.0,
        ),
        (
            vec![
                ("__name__", "traffic".to_owned()),
                ("pod", "p1".to_owned()),
                ("env", "fixed".to_owned()),
            ],
            now_ms,
            1.0,
        ),
    ];
    let mut counts = rejection_counts(&nodes);
    let (st, body) = push_labeled(&nodes[0], "/r/q:loc", &base).unwrap();
    assert_eq!(st, 204, "{}", String::from_utf8_lossy(&body));
    assert_eq!(rejection_delta(&nodes, &mut counts), [(0, 0); 3]);

    // An invalid Snappy header is rejected only at the ingress.
    let (st, _) = nodes[1]
        .http("POST", "/r/q:loc/api/v1/write", &[0x80])
        .unwrap();
    assert_eq!(st, 400);
    assert_eq!(
        rejection_delta(&nodes, &mut counts),
        [(0, 0), (0, 1), (0, 0)]
    );

    // Reject from ALL 3 ingress nodes: every response must report the EXACT SAME rejecting
    // storage primary node ID (never confused with the forwarding ingress node ID!).
    let extra = vec![(
        vec![
            ("__name__", "rejected_only".to_owned()),
            ("zz", "redacted".to_owned()),
        ],
        now_ms,
        1.0,
    )];
    let mut scopes_seen = Vec::new();
    let mut deltas = Vec::new();
    for (idx, node) in nodes.iter().enumerate() {
        let (st429, body429) = push_labeled(node, "/r/q:loc", &extra).unwrap();
        let msg = String::from_utf8_lossy(&body429).into_owned();
        assert_eq!(st429, 429, "ingress {}: {msg}", idx + 1);
        assert!(
            msg.contains("attribution_scope=local_node(node-1,"),
            "ingress {}: must declare rejecting storage node scope: {msg}",
            idx + 1
        );
        assert!(
            msg.contains("primary_tablets, window=15m, confirmed_15m=2)"),
            "ingress {}: must declare window and denominator: {msg}",
            idx + 1
        );
        assert!(
            msg.contains("pod(2 vals, 2/2 = 100.00% confirmed_15m)"),
            "ingress {}: {msg}",
            idx + 1
        );
        assert!(
            !msg.contains("rejected_only") && !msg.contains("redacted") && !msg.contains("env("),
            "ingress {}: leak: {msg}",
            idx + 1
        );
        let start = msg.find("attribution_scope=local_node(").unwrap();
        let end = msg[start..].find(')').unwrap() + start + 1;
        scopes_seen.push(msg[start..end].to_owned());
        deltas.push(rejection_delta(&nodes, &mut counts));
    }
    assert_eq!(scopes_seen[0], scopes_seen[1]);
    assert_eq!(scopes_seen[1], scopes_seen[2]);
    // Scope 2 with k=1 maps to tablet 13 on node 1, independent of ingress.
    assert_eq!(
        deltas,
        [
            [(1, 1), (0, 0), (0, 0)],
            [(1, 0), (0, 1), (0, 0)],
            [(1, 0), (0, 0), (0, 1)],
        ]
    );
}
