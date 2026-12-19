// SPDX-License-Identifier: Apache-2.0

use super::*;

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
        metrics_text.contains("hourwing_governance_quota_rejections_total "),
        "{metrics_text}"
    );
    assert!(
        !metrics_text.contains("acme:payments"),
        "tenant label leak in /metrics"
    );
}
