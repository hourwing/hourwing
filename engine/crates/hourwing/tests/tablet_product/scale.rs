// SPDX-License-Identifier: Apache-2.0

use super::*;

#[path = "scale/query_timing.rs"]
mod query_timing;
#[path = "scale/write_timing.rs"]
mod write_timing;

const ROUTE: &str = "/r/large";

pub(super) fn gateway(root: &Path, manifest: &Path, tls: &Path) -> Node {
    gateway_with_env(root, manifest, tls, &[])
}

pub(super) fn gateway_with_env(
    root: &Path,
    manifest: &Path,
    tls: &Path,
    env: &[(&str, &str)],
) -> Node {
    let external = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let child = spawn(
        Command::new(root.join("hourwing-test-server"))
            .envs(env.iter().copied())
            .args(["--role", "gateway", "--tablet-config"])
            .arg(manifest)
            .arg("--peer-tls-dir")
            .arg(tls.join("gateway"))
            .arg("--listen")
            .arg(external.to_string())
            .args(["--threads", "2"])
            .stderr(Stdio::from(File::create(root.join("gateway.log")).unwrap())),
    );
    Node {
        id: 0,
        external,
        peer: external,
        dir: root.to_owned(),
        tls: tls.to_owned(),
        child: Some(child),
    }
}

fn exercise_cluster(count: u64) {
    let root = tempfile::tempdir().unwrap();
    let (mut nodes, tls, manifest) = start_storage_cluster(
        root.path(),
        json!({"cluster": "scale", "route_key_shared_k": {"large": 32}}),
        count,
        64,
    );
    wait_for_ready_ingresses(&nodes);
    let gateway = gateway(root.path(), &manifest, &tls);
    wait_for_ready_ingresses(std::slice::from_ref(&gateway));
    let learners = json!((4..=count).collect::<Vec<_>>());
    let ids: Vec<_> = (0..2048).map(|index| index.to_string()).collect();
    let write_wave = |ingress: &Node, wave: i64| {
        let batch: Vec<_> = ids
            .iter()
            .map(|id| ("pressure", id.as_str(), TIME_MS + wave * 1000, wave as f64))
            .collect();
        let (code, body) = push(ingress, ROUTE, &batch).unwrap();
        assert_eq!(code, 204, "{}", String::from_utf8_lossy(&body));
    };
    write_wave(&gateway, 1);
    write_wave(nodes.last().unwrap(), 2);
    let (code, body) = gateway.http("GET", "/metrics", &[]).unwrap();
    assert_eq!(code, 200);
    let metrics = std::str::from_utf8(&body).unwrap();
    for stage in ["series_route", "body_digest", "sort_digest", "write_verify"] {
        let name = format!("hourwing_operation_seconds_count{{stage=\"{stage}\"}}");
        assert!(parse_count(metrics, &name) > 0, "missing {stage}");
    }
    let (code, body) = nodes[0].http("GET", "/metrics", &[]).unwrap();
    assert_eq!(code, 200);
    let metrics = std::str::from_utf8(&body).unwrap();
    for stage in [
        "primary_group",
        "verify_routing",
        "verify_lock_wait",
        "primary_prepare_wait",
        "primary_prepare",
        "primary_resolve",
        "primary_publish",
        "replica_prepare_wait",
        "replica_prepare",
    ] {
        let name = format!("hourwing_operation_seconds_count{{stage=\"{stage}\"}}");
        assert!(parse_count(metrics, &name) > 0, "missing {stage}");
    }
    let mut copies = BTreeMap::<u64, BTreeSet<String>>::new();
    for node in &nodes {
        let status = node.status().unwrap();
        assert_eq!(status["raft"]["members"], json!([1, 2, 3]));
        assert_eq!(status["raft"]["learners"], learners);
        let mut primary = 0;
        for tablet in status["storage"]["tablets"].as_array().unwrap() {
            let role = tablet["role"].as_str().unwrap().to_ascii_lowercase();
            primary += usize::from(role == "primary");
            assert_eq!(tablet["committed"], 2, "{tablet}");
            assert_eq!(tablet["durable"], 2, "{tablet}");
            assert!(copies
                .entry(tablet["tablet"].as_u64().unwrap())
                .or_default()
                .insert(role));
        }
        assert!((primary as f64 / (64.0 / count as f64) - 1.0).abs() <= 0.10);
        assert_eq!(
            values(node, ROUTE, "sum(pressure)", TIME_MS / 1000 + 2),
            ["4096"]
        );
    }
    assert_eq!(copies.len(), 64);
    let roles = BTreeSet::from(["primary".to_owned(), "secondary".to_owned()]);
    assert!(copies.values().all(|pair| pair == &roles));
    let (code, body) = gateway.http("GET", "/api/v1/status/cluster", &[]).unwrap();
    assert_eq!(code, 200);
    let status: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(status["data"]["raft"]["learners"], learners);
    assert_eq!(
        status["data"]["nodes"].as_array().unwrap().len(),
        nodes.len()
    );
    assert_eq!(
        values(&gateway, ROUTE, "sum(pressure)", TIME_MS / 1000 + 1),
        ["2048"]
    );
    if count == 6 {
        nodes[5].kill();
        nodes[5].start(&manifest, false);
        wait_for_ready_ingresses(&nodes);
        assert_eq!(
            values(&nodes[5], ROUTE, "sum(pressure)", TIME_MS / 1000 + 2),
            ["4096"]
        );
        write_wave(&nodes[5], 3);
        assert_eq!(
            values(&gateway, ROUTE, "sum(pressure)", TIME_MS / 1000 + 3),
            ["6144"]
        );

        // Four processes survive, but only one can vote. Even a new route with no
        // data tablets needs a real quorum, independently of data replica availability.
        let leader = nodes[5].status().unwrap()["raft"]["leader"]
            .as_u64()
            .unwrap();
        for node in &mut nodes[..3] {
            if node.id != leader {
                node.kill();
            }
        }
        thread::sleep(Duration::from_secs(2));
        let (code, body) = push(&nodes[5], "/r/newscope", &[]).unwrap();
        assert_eq!(code, 503, "{}", String::from_utf8_lossy(&body));
    }
}

#[test]
fn control_plane_can_commit_without_storage_learners() {
    let root = tempfile::tempdir().unwrap();
    let (mut nodes, _, _) = start_storage_cluster(root.path(), json!({"cluster":"quorum"}), 6, 64);
    wait_for_ready_ingresses(&nodes);
    for learner in &mut nodes[3..] {
        learner.kill();
    }
    thread::sleep(Duration::from_secs(2));
    register(&nodes[0], "/r/voters");
    eventually("route committed by voters alone", || {
        nodes[..3]
            .iter()
            .all(|node| {
                node.status()
                    .is_ok_and(|status| status["raft"]["routes"]["voters"].is_number())
            })
            .then_some(())
    });
}

#[test]
fn storage_learners_serve_rf2_without_enlarging_the_quorum() {
    for count in 4..=6 {
        exercise_cluster(count);
    }
}

fn storage_rate_count(node: &Node) -> usize {
    metric_count(node, "hourwing_storage_rate_queries_total")
}

fn metric_count(node: &Node, metric: &str) -> usize {
    let (code, body) = node.http("GET", "/metrics", &[]).unwrap();
    assert_eq!(code, 200);
    parse_count(std::str::from_utf8(&body).unwrap(), metric)
}

fn parse_count(metrics: &str, metric: &str) -> usize {
    let prefix = format!("{metric} ");
    metrics
        .lines()
        .find_map(|line| line.strip_prefix(&prefix))
        .unwrap_or_else(|| panic!("missing {metric}"))
        .parse()
        .unwrap()
}

#[test]
fn cold_time_index_reads_survive_restart_and_late_writes_without_label_cache() {
    let root = tempfile::tempdir().unwrap();
    let (mut nodes, _, config) = start_nodes(root.path(), json!({"cluster":"budget"}));
    wait_for_ready_ingresses(&nodes);
    register(&nodes[0], ROUTE);
    let first = [
        ("heat_total", "a", TIME_MS, 12.0),
        ("heat_total", "b", TIME_MS, 2.0),
    ];
    assert_eq!(push(&nodes[0], ROUTE, &first).unwrap().0, 204);
    for node in &mut nodes {
        node.kill();
    }
    for node in &mut nodes {
        node.start_with_options(
            &config,
            false,
            &["--memory-budget-mib", "256", "--label-cache-mib", "0"],
        );
    }
    wait_for_ready_ingresses(&nodes);
    wait_for_dual_coverage(&nodes[0], "recovered cold directory");
    let seconds = TIME_MS / 1000;
    assert_eq!(values(&nodes[1], ROUTE, "sum(heat_total)", seconds), ["14"]);
    let later = [
        ("heat_total", "a", TIME_MS + 15_000, 27.0),
        ("heat_total", "b", TIME_MS + 15_000, 17.0),
        ("heat_total", "c", TIME_MS - 10_800_000, 8.0),
    ];
    assert_eq!(push(&nodes[2], ROUTE, &later).unwrap().0, 204);
    for node in &nodes {
        assert_eq!(metric_count(node, "hourwing_label_cache_budget_bytes"), 0);
        assert_eq!(metric_count(node, "hourwing_memory_http_query_slots"), 1);
        assert_eq!(
            metric_count(node, "hourwing_part_pages_cache_budget_bytes"),
            8 << 20
        );
        assert_eq!(
            values(node, ROUTE, r#"heat_total{id="c"}"#, seconds - 10_800),
            ["8"]
        );
        assert_eq!(
            values(node, ROUTE, r#"sum(heat_total{id=~"a|b"})"#, seconds + 15),
            ["44"]
        );
        let rate = values(node, ROUTE, "sum(rate(heat_total[5m]))", seconds + 15);
        assert!(!rate.is_empty());
        assert_eq!(
            rate,
            values(
                node,
                ROUTE,
                r#"sum(rate(heat_total{id!=""}[5m]))"#,
                seconds + 15
            )
        );
    }
    assert_eq!(
        nodes
            .iter()
            .map(|node| metric_count(node, "hourwing_series_directory_entries"))
            .sum::<usize>(),
        6
    );
    let mut total_receipts = 0;
    let mut replica_records = 0;
    for node in &nodes {
        let entries = metric_count(node, "hourwing_storage_retry_ledger_entries");
        total_receipts += entries;
        replica_records += metric_count(node, "hourwing_storage_replica_replay_entries");
        for metric in [
            "hourwing_primary_write_shared_flush_hints_total",
            "hourwing_primary_write_maintenance_yield_microseconds_total",
        ] {
            assert_eq!(metric_count(node, metric), 0, "{metric} on tiny writes");
        }
        assert_eq!(
            metric_count(node, "hourwing_storage_retry_ledger_charge_bytes"),
            entries * hourwing_tablet_contract::retry_ledger::RETRY_LEDGER_ENTRY_BYTES
        );
        metric_count(node, "hourwing_storage_l0_parts");
        metric_count(node, "hourwing_storage_l1_parts");
        assert_eq!(
            metric_count(node, "hourwing_storage_compact_staging_rows"),
            0
        );
    }
    assert!((1..=total_receipts).contains(&replica_records));
    assert!(nodes
        .iter()
        .any(|node| metric_count(node, "hourwing_label_cache_scans_total") > 0));
    wait_for_dual_coverage(&nodes[0], "dual coverage after cold writes");
}

#[test]
fn instant_rate_reuse_respects_late_samples_scope_and_current_tickets() {
    let root = tempfile::tempdir().unwrap();
    let (mut nodes, _, _) = start_nodes(root.path(), json!({"cluster":"rate-reuse"}));
    wait_for_ready_ingresses(&nodes);
    let seconds = TIME_MS / 1000;
    let write = |scope, time, value| {
        let (code, body) = push(&nodes[0], scope, &[("jobs_total", "a", time, value)]).unwrap();
        assert_eq!(code, 204, "{}", String::from_utf8_lossy(&body));
    };
    let hits = || {
        nodes
            .iter()
            .map(|node| metric_count(node, "hourwing_part_pages_cache_partial_hits_total"))
            .sum::<usize>()
    };
    let rate = |ingress: usize, scope| {
        let result = values(&nodes[ingress], scope, "sum(rate(jobs_total[5m]))", seconds);
        let reference = values(
            &nodes[ingress],
            scope,
            r#"sum(rate(jobs_total{id="a"}[5m]))"#,
            seconds,
        );
        assert_eq!(result, reference);
        result
    };
    write(ROUTE, TIME_MS - 60_000, 20.);
    write(ROUTE, TIME_MS - 30_000, 40.);
    let first = rate(0, ROUTE);
    assert_eq!(first.len(), 1);
    let before = hits();
    assert_eq!(rate(1, ROUTE), first);
    let repeated = hits() - before;
    assert!(repeated > 0);
    write(ROUTE, TIME_MS + 10_000, 105.);
    let before = hits();
    assert_eq!(rate(2, ROUTE), first);
    assert_eq!(hits() - before, repeated);

    // A late reset lands inside a previously computed window.
    write(ROUTE, TIME_MS - 45_000, 1.);
    let before = hits();
    let revised = rate(1, ROUTE);
    assert_ne!(first, revised);
    assert!(hits() - before < repeated);
    assert_eq!(rate(0, ROUTE), revised);
    assert!(values(&nodes[0], ROUTE, "sum(rate(other_total[5m]))", seconds).is_empty());
    let other = "/r/another";
    write(other, TIME_MS - 60_000, 2.);
    write(other, TIME_MS, 800.);
    assert_ne!(rate(0, other), revised);
    assert_eq!(rate(1, ROUTE), revised);
    for node in &nodes {
        let (code, body) = node.http("GET", "/metrics", &[]).unwrap();
        assert_eq!(code, 200);
        let metrics = std::str::from_utf8(&body).unwrap();
        let pages = parse_count(metrics, "hourwing_part_pages_cache_budget_bytes");
        let replies = parse_count(metrics, "hourwing_part_pages_cache_partial_bytes");
        assert!(replies <= (pages / 32).min(2 << 20));
        assert!(parse_count(metrics, "hourwing_part_pages_cache_bytes") <= pages);
    }

    // A cache hit may reuse data, never a prior routing or lease decision.
    let before = hits();
    assert_eq!(rate(0, ROUTE), revised);
    assert!(hits() > before);
    nodes[1].kill();
    nodes[2].kill();
    eventually("ingress lost its quorum", || {
        let (code, _) = nodes[0].http("GET", "/-/ready", &[]).ok()?;
        (code == 503).then_some(())
    });
    let (status, body) = query(&nodes[0], ROUTE, "sum(rate(jobs_total[5m]))", seconds).unwrap();
    assert_eq!(status, 503, "{}", String::from_utf8_lossy(&body));
}

#[test]
fn storage_windows_match_raw_across_peers_filters_boundaries_and_sparse_steps() {
    let root = tempfile::tempdir().unwrap();
    let (nodes, _, _) = start_nodes(
        root.path(),
        json!({"cluster":"window-merge","route_key_shared_k":{"large":8}}),
    );
    wait_for_ready_ingresses(&nodes);
    let mut raw = Vec::new();
    for index in 0..256 {
        let id = index.to_string();
        let mut labels = vec![
            ("__name__", "sensor"),
            ("cloud", "east"),
            ("device", "a"),
            ("env", if index % 7 == 0 { "dev" } else { "prod" }),
            ("host", if index % 2 == 0 { "one" } else { "two" }),
            ("id", &id),
        ];
        if index % 3 == 0 {
            labels.push(("rack", "west"));
        }
        // At T with offset -59s999ms the exact bounds are (T-1ms, T+59999ms].
        let v = if index % 7 == 0 {
            1000.0
        } else {
            -(index as f64)
        };
        let samples = [
            Sample {
                timestamp: TIME_MS - 1,
                value: 9999.0,
            },
            Sample {
                timestamp: TIME_MS,
                value: v - 1.0,
            },
            Sample {
                timestamp: TIME_MS + 30_000,
                value: f64::from_bits(0x7ff0_0000_0000_0002),
            },
            Sample {
                timestamp: TIME_MS + 59_999,
                value: v,
            },
            Sample {
                timestamp: TIME_MS + 60_000,
                value: 19999.0,
            },
        ];
        encode_series(&mut raw, &labels, &samples);
    }
    let (code, body) = nodes[0]
        .http("POST", "/r/large/api/v1/write", &snappy_compress(&raw))
        .unwrap();
    assert_eq!(code, 204, "{}", String::from_utf8_lossy(&body));
    let time = TIME_MS / 1000;
    let selector = r#"sensor{env="prod",host=~"one|two",rack!="west",absent="",id!~"1",id!="4"}"#;
    let reference = selector.replace("sensor{", r#"{__name__=~"sensor","#);
    let completed = "hourwing_storage_window_queries_total";
    let bytes = |node: &Node, kind: &str| {
        metric_count(
            node,
            &format!("hourwing_peer_read_body_bytes_total{{kind=\"{kind}\"}}"),
        )
    };
    for node in &nodes {
        let expression =
            format!("max by (host,cloud,device) (max_over_time({selector}[1m] offset -59s999ms))");
        let before = metric_count(node, completed);
        let (raw, partial) = (bytes(node, "raw"), bytes(node, "partial"));
        assert_eq!(values(node, ROUTE, &expression, time), ["-2", "-5"]);
        assert_eq!(metric_count(node, completed), before + 1);
        assert_eq!(bytes(node, "raw"), raw);
        assert!(bytes(node, "partial") > partial);
        assert_eq!(
            values(node, ROUTE, &expression.replace(selector, &reference), time),
            ["-2", "-5"]
        );
        assert_eq!(metric_count(node, completed), before + 1);
        assert!(bytes(node, "raw") > raw);
    }
    let node = &nodes[0];
    // Exercise borrowed keys (including the omitted rack), stale markers
    // and both ends of a shifted one-step window against the raw evaluator.
    for (outer, inner, label) in [
        ("min", "min", "rack"),
        ("max", "max", "host"),
        ("min", "first", "host"),
        ("max", "last", "rack"),
        ("max", "count", "host"),
        ("min", "max", "rack,cloud"),
        ("max", "min", "cloud,host"),
        ("min", "min", "cloud,host"),
        ("max", "max", "rack,cloud"),
        ("max", "avg", "rack,cloud"),
    ] {
        let input = r#"sensor{env="prod"}"#;
        let expr =
            format!("{outer} by ({label}) ({inner}_over_time({input}[1m] offset -59s999ms))");
        let raw = expr.replace(input, r#"{__name__=~"sensor",env="prod"}"#);
        let before = metric_count(node, completed);
        let actual = values(node, ROUTE, &expr, time);
        assert_eq!(actual.len(), 2);
        assert_eq!(metric_count(node, completed), before + 1);
        assert_eq!(actual, values(node, ROUTE, &raw, time), "{expr}");
        assert_eq!(metric_count(node, completed), before + 1);
    }
    let matrix = |expr: &str| {
        let params = form_urlencoded::Serializer::new(String::new())
            .append_pair("query", expr)
            .append_pair("start", &(time - 90).to_string())
            .append_pair("end", &(time + 180).to_string())
            .append_pair("step", "30")
            .finish();
        let (code, body) = node
            .http("GET", &format!("{ROUTE}/api/v1/query_range?{params}"), &[])
            .unwrap();
        assert_eq!(code, 200, "{expr}: {}", String::from_utf8_lossy(&body));
        let value: Value = serde_json::from_slice(&body).unwrap();
        let rows = value["data"]["result"].as_array().unwrap();
        assert!(!rows.is_empty());
        let mut points = BTreeMap::new();
        for row in rows {
            for pair in row["values"].as_array().unwrap() {
                let key = (row["metric"].to_string(), pair[0].to_string());
                let value = pair[1].as_str().unwrap().parse::<f64>().unwrap();
                assert!(points.insert(key, value).is_none());
            }
        }
        points
    };
    for (op, func, offset) in [
        ("max", "max", " offset -59s999ms"),
        ("sum", "sum", " offset 30s"),
        ("min", "min", ""),
        ("avg", "avg", ""),
        ("avg", "count", ""),
        ("sum", "present", ""),
        ("max", "last", ""),
        ("min", "first", ""),
    ] {
        let expr =
            format!("{op} by (device,absent,host) ({func}_over_time({selector}[1m]{offset}))");
        let before = metric_count(node, completed);
        let actual = matrix(&expr);
        assert_eq!(metric_count(node, completed), before + 1, "{expr}");
        let expected = matrix(&expr.replace(selector, &reference));
        assert_eq!(metric_count(node, completed), before + 1);
        assert_eq!(actual.len(), expected.len());
        for (key, v) in expected {
            assert!((actual[&key] - v).abs() < 1e-9, "{expr} {key:?}");
        }
    }
}

#[test]
fn storage_windows_replan_without_reusing_data_or_repeating_declines() {
    let root = tempfile::tempdir().unwrap();
    let (nodes, _, _) = start_nodes(
        root.path(),
        json!({"cluster":"window-cost","route_key_shared_k":{"large":8}}),
    );
    wait_for_ready_ingresses(&nodes);
    let node = &nodes[0];
    let write = |ids: std::ops::Range<i64>, timestamp| {
        let mut raw = Vec::new();
        for id in ids {
            encode_series(
                &mut raw,
                &[
                    ("__name__", "temperature"),
                    ("env", "prod"),
                    ("id", &id.to_string()),
                ],
                &[Sample {
                    timestamp,
                    value: id as f64,
                }],
            );
        }
        let (code, body) = nodes[1]
            .http("POST", "/r/large/api/v1/write", &snappy_compress(&raw))
            .unwrap();
        assert_eq!(code, 204, "{}", String::from_utf8_lossy(&body));
    };
    let plans = |kind| {
        metric_count(
            node,
            &format!("hourwing_window_plans_total{{placement=\"{kind}\"}}"),
        )
    };
    let partial_bytes = || {
        metric_count(
            node,
            r#"hourwing_peer_read_body_bytes_total{kind="partial"}"#,
        )
    };
    let expr = r#"max(max_over_time(temperature{env="prod"}[1m]))"#;
    let time = TIME_MS / 1000;
    write(0..1, TIME_MS);
    assert_eq!(values(node, ROUTE, expr, time), ["0"]);
    let initial_bytes = partial_bytes();
    assert!(initial_bytes > 0);
    assert_eq!(values(node, ROUTE, expr, time), ["0"]);
    assert_eq!(plans("sample_raw"), 1);
    assert_eq!(values(node, ROUTE, expr, time), ["0"]);
    assert_eq!(plans("raw_bytes"), 1);
    assert_eq!(partial_bytes(), initial_bytes);

    // Preserve the filter and grid but add new contributors. The next ordinary
    // evaluation must see them, and the one after that should reduce remotely.
    write(1..512, TIME_MS + 1000);
    assert_eq!(values(node, ROUTE, expr, time + 1), ["511"]);
    assert_eq!(plans("raw_bytes"), 2);
    assert_eq!(values(node, ROUTE, expr, time + 2), ["511"]);
    assert!(partial_bytes() > initial_bytes);
    assert_eq!(plans("storage"), 2);

    let unique = "max by (id) (max_over_time(temperature[1m]))";
    let first = values(node, ROUTE, unique, time + 2);
    assert_eq!(first.len(), 512);
    let after_decline = partial_bytes();
    assert_eq!(metric_count(node, "hourwing_window_declines_total"), 1);
    assert_eq!(values(node, ROUTE, unique, time + 3), first);
    assert_eq!(plans("raw_groups"), 1);
    assert_eq!(partial_bytes(), after_decline);
    assert_eq!(metric_count(node, "hourwing_window_declines_total"), 1);

    // With several samples per ID the same cardinality ratio can now
    // justify transmitting just one compact extremum per series.
    let mut raw = Vec::new();
    for id in 0..2048 {
        let samples: Vec<_> = (0..12)
            .map(|j| Sample {
                timestamp: TIME_MS + j * 1000,
                value: (id * 100 + j) as f64,
            })
            .collect();
        encode_series(
            &mut raw,
            &[
                ("__name__", "watts"),
                ("id", &id.to_string()),
                ("zone", if id % 2 == 0 { "east" } else { "west" }),
            ],
            &samples,
        );
    }
    let (status, _) = nodes[1]
        .http("POST", "/r/large/api/v1/write", &snappy_compress(&raw))
        .unwrap();
    assert_eq!(status, 204);
    let dense = "max by (id) (max_over_time(watts[1m]))";
    let result = values(node, ROUTE, dense, time + 12);
    assert_eq!(result.len(), 2048);
    assert!(result.iter().any(|v| v == "204711"));
    assert_eq!(metric_count(node, "hourwing_window_declines_total"), 1);
    let before = partial_bytes();
    let narrow = r#"max(max_over_time(watts{id="15"}[1m]))"#;
    assert_eq!(values(node, ROUTE, narrow, time + 12), ["1511"]);
    assert_eq!(metric_count(node, "hourwing_window_first_raw_total"), 1);
    assert_eq!(partial_bytes(), before);
    let grouped = "max by (zone) (max_over_time(watts[1m]))";
    let mut result = values(node, ROUTE, grouped, time + 12);
    result.sort();
    assert_eq!(result, ["204611", "204711"]);
    assert!(metric_count(node, "hourwing_window_node_batches_total") > 0);
    assert!(metric_count(node, "hourwing_window_node_merges_total") > 0);
}

#[test]
fn storage_rate_matches_full_selection_with_resets_and_missing_groups() {
    let root = tempfile::tempdir().unwrap();
    let (nodes, _, _) = start_nodes(
        root.path(),
        json!({
            "cluster": "dashboard", "route_key_shared_k": {"large": 32}
        }),
    );
    wait_for_ready_ingresses(&nodes);
    let mut raw = Vec::new();
    for index in 0..256 {
        let id = index.to_string();
        let mut labels = vec![("__name__", "pressure_total"), ("id", id.as_str())];
        if index % 3 != 0 {
            labels.push((
                "instance",
                if index % 2 == 0 { "instance" } else { "server" },
            ));
        }
        let samples = [
            Sample {
                timestamp: TIME_MS - 300_000,
                value: 99.0,
            },
            Sample {
                timestamp: TIME_MS - 60_000,
                value: 40.0,
            },
            Sample {
                timestamp: TIME_MS - 30_000,
                value: 1.0,
            },
            Sample {
                timestamp: TIME_MS,
                value: 20.0,
            },
        ];
        encode_series(&mut raw, &labels, &samples);
    }
    let (code, body) = nodes[0]
        .http("POST", "/r/large/api/v1/write", &snappy_compress(&raw))
        .unwrap();
    assert_eq!(code, 204, "{}", String::from_utf8_lossy(&body));
    for node in &nodes {
        for (group, expected_groups) in [("by (instance)", 3), ("", 1), ("by (absent)", 1)] {
            let result = |selector: &str| {
                let expression = format!("sum {group} (rate({selector}[5m]))");
                let (status, body) = query(node, ROUTE, &expression, TIME_MS / 1000).unwrap();
                assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
                let parsed: Value = serde_json::from_slice(&body).unwrap();
                let rows = parsed["data"]["result"].as_array().unwrap();
                assert_eq!(rows.len(), expected_groups);
                rows.iter()
                    .map(|row| {
                        assert_eq!(row["value"][0].as_f64(), Some((TIME_MS / 1000) as f64));
                        (
                            row["metric"].to_string(),
                            row["value"][1].as_str().unwrap().parse::<f64>().unwrap(),
                        )
                    })
                    .collect::<BTreeMap<_, _>>()
            };
            let before = storage_rate_count(node);
            let partial = result("pressure_total");
            assert_eq!(storage_rate_count(node), before + 1);
            let filtered = result(r#"pressure_total{id=~".+"}"#);
            assert_eq!(storage_rate_count(node), before + 2);
            let reference = result(r#"{__name__=~"pressure_total"}"#);
            assert_eq!(storage_rate_count(node), before + 2);
            assert_eq!(partial.len(), expected_groups);
            assert_eq!(filtered.len(), expected_groups);
            for (metric, value) in reference {
                assert!((partial[&metric] - value).abs() < 1e-9);
                assert!((filtered[&metric] - value).abs() < 1e-9);
            }
            let matrix = |selector: &str| {
                let params = form_urlencoded::Serializer::new(String::new())
                    .append_pair("query", &format!("sum {group} (rate({selector}[5m]))"))
                    .append_pair("start", &(TIME_MS / 1000 - 90).to_string())
                    .append_pair("end", &(TIME_MS / 1000 + 305).to_string())
                    .append_pair("step", "30")
                    .finish();
                let (status, body) = node
                    .http("GET", &format!("{ROUTE}/api/v1/query_range?{params}"), &[])
                    .unwrap();
                assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
                let parsed: Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(parsed["data"]["resultType"], "matrix");
                let rows = parsed["data"]["result"].as_array().unwrap();
                assert_eq!(rows.len(), expected_groups);
                let mut points = BTreeMap::new();
                for row in rows {
                    for pair in row["values"].as_array().unwrap() {
                        let key = (row["metric"].to_string(), pair[0].to_string());
                        let value = pair[1].as_str().unwrap().parse::<f64>().unwrap();
                        assert!(points.insert(key, value).is_none());
                    }
                }
                points
            };
            let actual = matrix("pressure_total");
            assert_eq!(storage_rate_count(node), before + 3);
            let expected = matrix(r#"{__name__=~"pressure_total"}"#);
            assert_eq!(storage_rate_count(node), before + 3);
            assert_eq!(actual.len(), 11 * expected_groups);
            assert_eq!(actual.len(), expected.len());
            for (key, value) in expected {
                assert!((actual[&key] - value).abs() < 1e-9);
            }
        }
    }
}

#[test]
fn storage_pushdown_covers_alerting_counters_histograms_and_instant_selectors() {
    let root = tempfile::tempdir().unwrap();
    let (nodes, _, _) = start_nodes(
        root.path(),
        json!({
            "cluster": "w3-alerts",
            "route_key_shared_k": {"large": 16}
        }),
    );
    wait_for_ready_ingresses(&nodes);

    let mut raw = Vec::new();
    let services = ["api", "billing", "checkout", "search"];
    let statuses = ["200", "500"];
    let buckets = [
        ("0.1", 10.0_f64),
        ("0.5", 45.0_f64),
        ("1.0", 90.0_f64),
        ("+Inf", 100.0_f64),
    ];

    for idx in 0..192_usize {
        let svc = services[idx % services.len()];
        let status = statuses[(idx / services.len()) % statuses.len()];
        let env = if idx % 6 == 0 { "staging" } else { "prod" };
        let pod = format!("pod-{idx}");

        // Counter metric with resets across scrapes.
        encode_series(
            &mut raw,
            &[
                ("__name__", "http_requests_total"),
                ("env", env),
                ("service", svc),
                ("status", status),
                ("pod", &pod),
            ],
            &[
                Sample {
                    timestamp: TIME_MS - 240_000,
                    value: (idx as f64) * 5.0 + 10.0,
                },
                Sample {
                    timestamp: TIME_MS - 120_000,
                    value: if idx % 5 == 0 {
                        2.0
                    } else {
                        (idx as f64) * 5.0 + 40.0
                    },
                },
                Sample {
                    timestamp: TIME_MS - 60_000,
                    value: (idx as f64) * 5.0 + 70.0,
                },
                Sample {
                    timestamp: TIME_MS,
                    value: (idx as f64) * 5.0 + 110.0,
                },
            ],
        );

        // Gauge metric with negative values and changes.
        encode_series(
            &mut raw,
            &[
                ("__name__", "node_temp"),
                ("env", env),
                ("service", svc),
                ("pod", &pod),
            ],
            &[
                Sample {
                    timestamp: TIME_MS - 180_000,
                    value: -10.0 + (idx % 7) as f64,
                },
                Sample {
                    timestamp: TIME_MS - 60_000,
                    value: -4.0 + (idx % 11) as f64,
                },
                Sample {
                    timestamp: TIME_MS,
                    value: 3.5 + (idx % 13) as f64,
                },
            ],
        );

        // Classic histogram buckets (`_bucket`) for `histogram_quantile`.
        if idx < 64 {
            for (le, base) in buckets {
                let scale = 1.0 + (idx % 4) as f64;
                encode_series(
                    &mut raw,
                    &[
                        ("__name__", "http_duration_bucket"),
                        ("env", env),
                        ("service", svc),
                        ("pod", &pod),
                        ("le", le),
                    ],
                    &[
                        Sample {
                            timestamp: TIME_MS - 240_000,
                            value: base * scale,
                        },
                        Sample {
                            timestamp: TIME_MS - 120_000,
                            value: base * scale * 2.0,
                        },
                        Sample {
                            timestamp: TIME_MS,
                            value: base * scale * 4.0,
                        },
                    ],
                );
            }
        }
    }

    let (code, body) = nodes[0]
        .http("POST", "/r/large/api/v1/write", &snappy_compress(&raw))
        .unwrap();
    assert_eq!(code, 204, "{}", String::from_utf8_lossy(&body));

    let node = &nodes[0];
    let time = TIME_MS / 1000;
    let instant_map = |expr: &str| -> (BTreeMap<String, f64>, Value) {
        let (status, body) = query(node, ROUTE, expr, time).unwrap();
        assert_eq!(status, 200, "{expr}: {}", String::from_utf8_lossy(&body));
        let parsed: Value = serde_json::from_slice(&body).unwrap();
        let rows = parsed["data"]["result"].as_array().unwrap();
        assert!(!rows.is_empty(), "empty instant result for {expr}");
        let map = rows
            .iter()
            .map(|row| {
                (
                    row["metric"].to_string(),
                    row["value"][1].as_str().unwrap().parse::<f64>().unwrap(),
                )
            })
            .collect();
        (map, parsed)
    };
    let range_map = |expr: &str| -> BTreeMap<(String, String), f64> {
        let params = form_urlencoded::Serializer::new(String::new())
            .append_pair("query", expr)
            .append_pair("start", &(time - 60).to_string())
            .append_pair("end", &time.to_string())
            .append_pair("step", "30")
            .finish();
        let (status, body) = node
            .http("GET", &format!("{ROUTE}/api/v1/query_range?{params}"), &[])
            .unwrap();
        assert_eq!(status, 200, "{expr}: {}", String::from_utf8_lossy(&body));
        let parsed: Value = serde_json::from_slice(&body).unwrap();
        let rows = parsed["data"]["result"].as_array().unwrap();
        assert!(!rows.is_empty(), "empty range result for {expr}");
        let mut out = BTreeMap::new();
        for row in rows {
            for pair in row["values"].as_array().unwrap() {
                out.insert(
                    (row["metric"].to_string(), pair[0].to_string()),
                    pair[1].as_str().unwrap().parse::<f64>().unwrap(),
                );
            }
        }
        out
    };

    let bytes = |kind: &str| {
        metric_count(
            node,
            &format!("hourwing_peer_read_body_bytes_total{{kind=\"{kind}\"}}"),
        )
    };

    // 1. Multi-label counter/gauge/instant/count/group pushdown + exact parity vs raw evaluator.
    let cases = [
        (
            r#"sum by (service, status) (rate(http_requests_total{env="prod"}[5m]))"#,
            r#"sum by (service, status) (rate({__name__=~"http_requests_total",env="prod"}[5m]))"#,
            "hourwing_storage_rate_queries_total",
        ),
        (
            r#"sum by (service, status) (increase(http_requests_total{env="prod"}[5m]))"#,
            r#"sum by (service, status) (increase({__name__=~"http_requests_total",env="prod"}[5m]))"#,
            "hourwing_storage_window_queries_total",
        ),
        (
            r#"sum by (service) (irate(http_requests_total{env="prod"}[5m]))"#,
            r#"sum by (service) (irate({__name__=~"http_requests_total",env="prod"}[5m]))"#,
            "hourwing_storage_window_queries_total",
        ),
        (
            r#"avg by (service) (delta(node_temp{env="prod"}[5m]))"#,
            r#"avg by (service) (delta({__name__=~"node_temp",env="prod"}[5m]))"#,
            "hourwing_storage_window_queries_total",
        ),
        (
            r#"max by (service) (idelta(node_temp{env="prod"}[5m]))"#,
            r#"max by (service) (idelta({__name__=~"node_temp",env="prod"}[5m]))"#,
            "hourwing_storage_window_queries_total",
        ),
        (
            r#"sum by (service) (changes(node_temp{env="prod"}[5m]))"#,
            r#"sum by (service) (changes({__name__=~"node_temp",env="prod"}[5m]))"#,
            "hourwing_storage_window_queries_total",
        ),
        (
            r#"sum by (service) (resets(http_requests_total{env="prod"}[5m]))"#,
            r#"sum by (service) (resets({__name__=~"http_requests_total",env="prod"}[5m]))"#,
            "hourwing_storage_window_queries_total",
        ),
        (
            r#"count by (service, status) (http_requests_total{env="prod"})"#,
            r#"count by (service, status) ({__name__=~"http_requests_total",env="prod"})"#,
            "hourwing_storage_window_queries_total",
        ),
        (
            r#"group by (service, status) (http_requests_total{env="prod"})"#,
            r#"group by (service, status) ({__name__=~"http_requests_total",env="prod"})"#,
            "hourwing_storage_window_queries_total",
        ),
        (
            r#"avg by (service) (node_temp{env="prod"})"#,
            r#"avg by (service) ({__name__=~"node_temp",env="prod"})"#,
            "hourwing_storage_window_queries_total",
        ),
        (
            r#"histogram_quantile(0.95, sum by (le, service) (rate(http_duration_bucket{env="prod"}[5m])))"#,
            r#"histogram_quantile(0.95, sum by (le, service) (rate({__name__=~"http_duration_bucket",env="prod"}[5m])))"#,
            "hourwing_storage_rate_queries_total",
        ),
        (
            r#"round(histogram_quantile(0.99, sum by (le, service) (increase(http_duration_bucket{env="prod"}[5m]))) * 1000, 1)"#,
            r#"round(histogram_quantile(0.99, sum by (le, service) (increase({__name__=~"http_duration_bucket",env="prod"}[5m]))) * 1000, 1)"#,
            "hourwing_storage_window_queries_total",
        ),
    ];

    let mut total_partial_bytes = 0usize;
    let mut total_raw_bytes = 0usize;
    for (pushed, raw_ref, counter_metric) in cases {
        let count_before = metric_count(node, counter_metric);
        let p_before = bytes("partial");
        let r_before = bytes("raw");
        let (actual, actual_json) = instant_map(pushed);
        assert_eq!(
            metric_count(node, counter_metric),
            count_before + 1,
            "instant did not use storage pushdown: {pushed}"
        );
        assert_eq!(bytes("raw"), r_before, "instant leaked raw bytes: {pushed}");
        let p_delta = bytes("partial") - p_before;
        assert!(p_delta > 0, "expected partial bytes for {pushed}");
        total_partial_bytes += p_delta;

        let r_before = bytes("raw");
        let (expected, expected_json) = instant_map(raw_ref);
        assert_eq!(metric_count(node, counter_metric), count_before + 1);
        let r_delta = bytes("raw") - r_before;
        assert!(r_delta > 0, "expected raw bytes for {raw_ref}");
        total_raw_bytes += r_delta;

        assert_eq!(actual.len(), expected.len(), "{pushed}");
        for (k, v) in &expected {
            assert!(
                (actual[k] - v).abs() < 1e-9,
                "instant mismatch on {pushed} {k}: got {} expected {v}",
                actual[k]
            );
        }
        assert_eq!(
            actual_json.get("warnings"),
            expected_json.get("warnings"),
            "warnings mismatch on {pushed}"
        );
        assert_eq!(
            actual_json.get("infos"),
            expected_json.get("infos"),
            "infos mismatch on {pushed}"
        );

        // Verify range query parity too.
        let range_before = metric_count(node, counter_metric);
        let actual_r = range_map(pushed);
        assert_eq!(
            metric_count(node, counter_metric),
            range_before + 1,
            "range did not use storage pushdown: {pushed}"
        );
        let expected_r = range_map(raw_ref);
        assert_eq!(actual_r.len(), expected_r.len(), "range {pushed}");
        for (k, v) in &expected_r {
            assert!(
                (actual_r[k] - v).abs() < 1e-9,
                "range mismatch on {pushed} {k:?}: got {} expected {v}",
                actual_r[k]
            );
        }
    }

    // Binary RPC 33 node batching ran and partial wire bytes are significantly lower than raw.
    assert!(metric_count(node, "hourwing_window_node_batches_total") > 0);
    assert!(
        total_partial_bytes < total_raw_bytes,
        "expected partial bytes ({total_partial_bytes}) < raw bytes ({total_raw_bytes})"
    );

    // 2. Non-counter metric with `rate()` falls back cleanly and preserves Prometheus 3.16 info annotation.
    let rate_before = storage_rate_count(node);
    let (_, non_counter_json) =
        instant_map(r#"sum by (service) (rate(node_temp{env="prod"}[5m]))"#);
    assert_eq!(storage_rate_count(node), rate_before);
    let infos = non_counter_json["infos"]
        .as_array()
        .expect("expected non-counter info annotation");
    assert!(
        infos.iter().any(|m| m
            .as_str()
            .is_some_and(|s| s.contains("might not be a counter"))),
        "missing Prometheus 3.16 non-counter info: {infos:?}"
    );
}
