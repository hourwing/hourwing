// SPDX-License-Identifier: Apache-2.0
//! Three-node RF=2 PromQL query-timing correlation regression (single-process coordinator scope).
//!
//! Correlates `hourwing_cluster::query_attempt` (`coordinator_query`, `attempt_id` +
//! `partial_query_id`) with `hourwing_cluster::query_timing` (`partial_query`, `query_id`) inside
//! one coordinator process and sampling stage, paired against a default-disabled control.
//! Neither ID propagates to peers (not cross-process tracing). Concurrent requests in the quiet
//! window carry no client request ID into logs, so they are verified as an unordered 1-to-1 set
//! joined by `partial_query_id == query_id` and ordinary owner batches by `attempt_id`.
//!
//! Run serially from `engine/`:
//! `cargo test --offline --locked -p hourwing --test tablet_product scale::query_timing:: -- --test-threads=1 --nocapture`

use super::*;
use std::sync::Barrier;

const TABLETS: u16 = 32;
const QUERY_TARGET: &str = "hourwing_cluster::query_attempt";
const ORDINARY_TARGET: &str = "hourwing_cluster::query_attempt::ordinary";
const PARTIAL_TARGET: &str = "hourwing_cluster::query_timing";
const ENABLED_LOG_FILTER: &str =
    "info,openraft=warn,hourwing_cluster::query_timing=trace,hourwing_cluster::query_attempt=trace";

const QUERY_TOKEN: &str = "private-query-bearer-secret-230";
const QUERY_PRINCIPAL: &str = "private-query-principal-230";
const OPS_TOKEN: &str = "private-ops-bearer-secret-230";
const OPS_PRINCIPAL: &str = "private-ops-principal-230";

const METRIC: &str = "private_pressure_total";
const NEG_METRIC: &str = "private_negative_total";
const LABEL_KEY: &str = "private_group";
const LABEL_VAL_A: &str = "private_alpha";
const LABEL_VAL_B: &str = "private_beta";
const ID_PREFIX: &str = "private_series_";
const NEG_ID_PREFIX: &str = "private_neg_";
const PRESSURE_SERIES: usize = 96;
const NEGATIVE_SERIES: usize = 16;

const REMOTE_COMPLETE_PHASES: &[&str] = &[
    "plan_ns",
    "fanout_ns",
    "inline_ns",
    "wait_ns",
    "collect_ns",
    "merge_ns",
];
const REMOTE_DECLINED_PHASES: &[&str] =
    &["plan_ns", "fanout_ns", "inline_ns", "wait_ns", "collect_ns"];
const PLAN_ONLY_PHASES: &[&str] = &["plan_ns"];

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct Profile {
    partial: &'static str,
    evaluation: &'static str,
    verification: &'static str,
    outcome: &'static str,
    partial_outcome: &'static str,
    fallback: Option<&'static str>,
}

const COMPLETE_PRODUCT: Profile = Profile {
    partial: "complete",
    evaluation: "product",
    verification: "passed",
    outcome: "ok",
    partial_outcome: "complete",
    fallback: None,
};
const ORDINARY_PLANNER_PINNED: Profile = Profile {
    partial: "ordinary",
    evaluation: "pinned",
    verification: "passed",
    outcome: "ok",
    partial_outcome: "ordinary",
    fallback: Some("planner"),
};
const INELIGIBLE_PINNED: Profile = Profile {
    partial: "ineligible",
    evaluation: "pinned",
    verification: "passed",
    outcome: "ok",
    partial_outcome: "ineligible",
    fallback: None,
};
const DECLINED_RAW: Profile = Profile {
    partial: "raw",
    evaluation: "raw",
    verification: "passed",
    outcome: "ok",
    partial_outcome: "raw",
    fallback: Some("declined"),
};
const INELIGIBLE_RAW: Profile = Profile {
    partial: "ineligible",
    evaluation: "raw",
    verification: "passed",
    outcome: "ok",
    partial_outcome: "ineligible",
    fallback: None,
};
const SCALAR_NO_TICKETS: Profile = Profile {
    partial: "ineligible",
    evaluation: "raw",
    verification: "no_tickets",
    outcome: "ok",
    partial_outcome: "ineligible",
    fallback: None,
};

#[derive(Clone, Debug)]
struct QueryResult {
    result_type: String,
    points: BTreeMap<(String, String), f64>,
    warnings: Option<Value>,
    infos: Option<Value>,
}

#[derive(Default)]
struct LogSlice {
    total_lines: usize,
    listening: bool,
    coordinators: Vec<Value>,
    owners: Vec<Value>,
    partials: Vec<Value>,
}

struct MetricsSnapshot {
    storage_rate: usize,
    partial_bytes: usize,
    raw_bytes: usize,
    sample_raw_plans: usize,
}

fn auth_metric_count(node: &Node, metric: &str) -> usize {
    let (code, body) = node
        .request("GET", "/metrics", &[], Some(OPS_TOKEN))
        .unwrap();
    assert_eq!(code, 200, "metrics request failed with HTTP {code}");
    parse_count(std::str::from_utf8(&body).unwrap(), metric)
}

fn metrics_snapshot(node: &Node) -> MetricsSnapshot {
    MetricsSnapshot {
        storage_rate: auth_metric_count(node, "hourwing_storage_rate_queries_total"),
        partial_bytes: auth_metric_count(
            node,
            r#"hourwing_peer_read_body_bytes_total{kind="partial"}"#,
        ),
        raw_bytes: auth_metric_count(node, r#"hourwing_peer_read_body_bytes_total{kind="raw"}"#),
        sample_raw_plans: auth_metric_count(
            node,
            r#"hourwing_window_plans_total{placement="sample_raw"}"#,
        ),
    }
}

fn auth_instant_query(node: &Node, expr: &str, seconds: i64) -> std::io::Result<(u16, Vec<u8>)> {
    let params = form_urlencoded::Serializer::new(String::new())
        .append_pair("query", expr)
        .append_pair("time", &seconds.to_string())
        .finish();
    node.request(
        "GET",
        &format!("{ROUTE}/api/v1/query?{params}"),
        &[],
        Some(QUERY_TOKEN),
    )
}

fn run_instant(node: &Node, expr: &str, seconds: i64) -> QueryResult {
    let (status, body) = auth_instant_query(node, expr, seconds).unwrap();
    assert_eq!(status, 200, "instant query failed with HTTP {status}");
    parse_promql_result(&body)
}

fn run_range(node: &Node, expr: &str, start: i64, end: i64, step: i64) -> QueryResult {
    let params = form_urlencoded::Serializer::new(String::new())
        .append_pair("query", expr)
        .append_pair("start", &start.to_string())
        .append_pair("end", &end.to_string())
        .append_pair("step", &step.to_string())
        .finish();
    let (status, body) = node
        .request(
            "GET",
            &format!("{ROUTE}/api/v1/query_range?{params}"),
            &[],
            Some(QUERY_TOKEN),
        )
        .unwrap();
    assert_eq!(status, 200, "range query failed with HTTP {status}");
    parse_promql_result(&body)
}

fn parse_promql_result(body: &[u8]) -> QueryResult {
    let parsed: Value = serde_json::from_slice(body).unwrap();
    assert_eq!(parsed["status"], "success");
    let result_type = parsed["data"]["resultType"].as_str().unwrap().to_owned();
    let mut points = BTreeMap::new();
    match result_type.as_str() {
        "vector" => {
            let rows = parsed["data"]["result"].as_array().unwrap();
            assert!(!rows.is_empty(), "expected non-empty vector result");
            for row in rows {
                let key = (row["metric"].to_string(), row["value"][0].to_string());
                let val = row["value"][1].as_str().unwrap().parse::<f64>().unwrap();
                assert!(points.insert(key, val).is_none());
            }
        }
        "matrix" => {
            let rows = parsed["data"]["result"].as_array().unwrap();
            assert!(!rows.is_empty(), "expected non-empty matrix result");
            for row in rows {
                for pair in row["values"].as_array().unwrap() {
                    let key = (row["metric"].to_string(), pair[0].to_string());
                    let val = pair[1].as_str().unwrap().parse::<f64>().unwrap();
                    assert!(points.insert(key, val).is_none());
                }
            }
        }
        "scalar" => {
            let pair = parsed["data"]["result"].as_array().unwrap();
            assert_eq!(pair.len(), 2);
            let val = pair[1].as_str().unwrap().parse::<f64>().unwrap();
            points.insert(("scalar".to_owned(), pair[0].to_string()), val);
        }
        other => panic!("unexpected PromQL resultType {other}"),
    }
    QueryResult {
        result_type,
        points,
        warnings: parsed.get("warnings").cloned(),
        infos: parsed.get("infos").cloned(),
    }
}

fn assert_query_results_equal(label: &str, actual: &QueryResult, expected: &QueryResult) {
    assert_eq!(actual.result_type, expected.result_type, "{label}");
    assert_eq!(actual.warnings, expected.warnings, "{label} warnings");
    assert_eq!(actual.infos, expected.infos, "{label} infos");
    assert_eq!(actual.points.len(), expected.points.len(), "{label} count");
    for (key, expected_val) in &expected.points {
        let actual_val = actual
            .points
            .get(key)
            .unwrap_or_else(|| panic!("{label}: missing result key"));
        assert!(
            (actual_val - expected_val).abs() < 1e-9,
            "{label}: value mismatch actual={actual_val} expected={expected_val}"
        );
    }
}

fn write_test_dataset(ingress: &Node) {
    let mut raw = Vec::new();
    for idx in 0..PRESSURE_SERIES {
        let id = format!("{ID_PREFIX}{idx}");
        let group = if idx % 2 == 0 {
            LABEL_VAL_A
        } else {
            LABEL_VAL_B
        };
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
        encode_series(
            &mut raw,
            &[
                ("__name__", METRIC),
                ("id", id.as_str()),
                (LABEL_KEY, group),
            ],
            &samples,
        );
    }
    for idx in 0..NEGATIVE_SERIES {
        let id = format!("{NEG_ID_PREFIX}{idx}");
        let samples = [
            Sample {
                timestamp: TIME_MS - 60_000,
                value: -1.0,
            },
            Sample {
                timestamp: TIME_MS,
                value: 100.0,
            },
        ];
        encode_series(
            &mut raw,
            &[
                ("__name__", NEG_METRIC),
                ("id", id.as_str()),
                (LABEL_KEY, LABEL_VAL_A),
            ],
            &samples,
        );
    }
    let body = snappy_compress(&raw);
    let path = format!("{ROUTE}/api/v1/write");
    eventually("confirmed multi-primary dataset write", || {
        let (code, _) = ingress
            .request("POST", &path, &body, Some(QUERY_TOKEN))
            .unwrap();
        if code == 503 {
            return None;
        }
        assert_eq!(code, 204, "dataset write failed with HTTP {code}");
        Some(())
    });
}

fn verify_confirmed_multi_primary_writes(nodes: &[Node]) -> (BTreeSet<u64>, BTreeSet<u64>) {
    let catalog = raft_disk_state(&nodes[0]);
    let mut copies = BTreeMap::<u64, BTreeMap<&'static str, (u64, u64)>>::new();
    let mut written_tablets = BTreeSet::new();
    let mut written_primaries = BTreeSet::new();
    for node in nodes {
        let status = node.status().unwrap();
        let storage = &status["storage"];
        assert_eq!(storage["node"], node.id);
        for replica in storage["tablets"].as_array().unwrap() {
            let tid = replica["tablet"].as_u64().unwrap();
            assert!((1..=u64::from(TABLETS)).contains(&tid));
            let entry = placement(&catalog, tid);
            assert_ne!(entry["primary"], entry["secondary"], "tablet {tid}");
            let role = match replica["role"].as_str().unwrap() {
                "Primary" => "primary",
                "Secondary" => "secondary",
                other => panic!("unexpected replica role {other}"),
            };
            assert_eq!(entry[role], node.id, "tablet {tid} {role}");
            assert_eq!(replica["epoch"], entry["epoch"], "tablet {tid} epoch");
            let committed = replica["committed"].as_u64().unwrap();
            let durable = replica["durable"].as_u64().unwrap();
            assert!(durable >= committed, "tablet {tid} durable < committed");
            assert!(
                copies
                    .entry(tid)
                    .or_default()
                    .insert(role, (committed, durable))
                    .is_none(),
                "duplicate replica role for tablet {tid}"
            );
            if role == "primary" && committed > 0 {
                written_tablets.insert(tid);
                written_primaries.insert(node.id);
            }
        }
    }
    assert_eq!(copies.len(), usize::from(TABLETS));
    for (tid, roles) in &copies {
        let (p_committed, _) = roles["primary"];
        let (s_committed, _) = roles["secondary"];
        assert_eq!(
            p_committed, s_committed,
            "tablet {tid} primary/secondary committed mismatch"
        );
    }
    assert!(
        written_primaries.len() >= 2,
        "expected writes routed across >=2 primaries, got primaries={written_primaries:?} tablets={}",
        written_tablets.len()
    );
    (written_tablets, written_primaries)
}

fn wait_for_warmup_readiness(node: &Node, seconds: i64) {
    let expr = format!("sum({METRIC})");
    let expected = (PRESSURE_SERIES as f64) * 20.0;
    eventually("coordinator query readiness warmup", || {
        let reply = match auth_instant_query(node, &expr, seconds) {
            Err(err) if err.kind() == std::io::ErrorKind::ConnectionRefused => return None,
            other => other.expect("warmup query transport"),
        };
        if reply.0 == 503 {
            let error: Value = serde_json::from_slice(&reply.1).expect("PromQL error JSON");
            if error["errorType"] == "unavailable" {
                return None;
            }
        }
        assert_eq!(reply.0, 200, "warmup query failed with HTTP {}", reply.0);
        let res = parse_promql_result(&reply.1);
        assert_eq!(res.points.len(), 1);
        let value = *res.points.values().next().unwrap();
        assert!((value - expected).abs() < 1e-9);
        Some(())
    });
}

fn read_log_since(node: &Node, start_line: usize) -> Option<LogSlice> {
    let raw = fs::read(node.dir.join("first.log")).expect("process first.log");
    // Wait until no log line is mid-write before judging completeness or absence.
    if !raw.ends_with(b"\n") {
        return None;
    }
    let text = std::str::from_utf8(&raw).expect("UTF-8 process log");
    let mut slice = LogSlice::default();
    for (idx, line) in text.lines().enumerate() {
        slice.total_lines = idx + 1;
        let event: Value = serde_json::from_str(line).expect("native JSON log line");
        if event["message"] == "HTTP API listening" && event["addr"] == node.external.to_string() {
            slice.listening = true;
        }
        if idx < start_line {
            continue;
        }
        match event["target"].as_str() {
            Some(QUERY_TARGET) => slice.coordinators.push(event),
            Some(ORDINARY_TARGET) => slice.owners.push(event),
            Some(PARTIAL_TARGET) => slice.partials.push(event),
            _ => {}
        }
    }
    Some(slice)
}

fn wait_for_log_slice(
    node: &Node,
    start_line: usize,
    min_coordinators: usize,
    min_partials: usize,
    label: &str,
) -> LogSlice {
    eventually(label, || {
        let slice = read_log_since(node, start_line)?;
        if !slice.listening
            || slice.coordinators.len() < min_coordinators
            || slice.partials.len() < min_partials
        {
            return None;
        }
        Some(slice)
    })
}

fn assert_no_sensitive_leaks_in_record(event: &Value) {
    let text = event.to_string();
    for forbidden in [
        QUERY_TOKEN,
        QUERY_PRINCIPAL,
        OPS_TOKEN,
        OPS_PRINCIPAL,
        ROUTE,
        "large",
        METRIC,
        NEG_METRIC,
        LABEL_KEY,
        LABEL_VAL_A,
        LABEL_VAL_B,
        ID_PREFIX,
        NEG_ID_PREFIX,
        "rate(",
        "__name__",
    ] {
        assert!(
            !text.contains(forbidden),
            "trace record leaked forbidden token/query/route/label metadata"
        );
    }
}

fn assert_no_sensitive_leaks_in_full_log(node: &Node) {
    let text = fs::read_to_string(node.dir.join("first.log")).expect("complete first.log");
    for forbidden in [
        QUERY_TOKEN,
        QUERY_PRINCIPAL,
        OPS_TOKEN,
        OPS_PRINCIPAL,
        ROUTE,
        METRIC,
        NEG_METRIC,
        LABEL_KEY,
        LABEL_VAL_A,
        LABEL_VAL_B,
        ID_PREFIX,
        NEG_ID_PREFIX,
        "rate(",
        "__name__",
    ] {
        assert!(
            !text.contains(forbidden),
            "node {} first.log leaked sensitive metadata",
            node.id
        );
    }
}

fn take_u64(fields: &mut serde_json::Map<String, Value>, key: &str) -> u64 {
    fields
        .remove(key)
        .unwrap_or_else(|| panic!("missing integer field {key}"))
        .as_u64()
        .unwrap_or_else(|| panic!("non-u64 field {key}"))
}

fn take_str(fields: &mut serde_json::Map<String, Value>, key: &str) -> String {
    fields
        .remove(key)
        .unwrap_or_else(|| panic!("missing string field {key}"))
        .as_str()
        .unwrap_or_else(|| panic!("non-string field {key}"))
        .to_owned()
}

fn parse_and_validate_partial(
    event: &Value,
    expected_outcome: Option<&str>,
    expected_fallback: Option<Option<&str>>,
    expected_phases: Option<&[&str]>,
) -> u64 {
    assert_no_sensitive_leaks_in_record(event);
    let mut fields = event.as_object().unwrap().clone();
    assert!(fields.remove("timestamp").is_some_and(|v| v.is_string()));
    assert_eq!(take_str(&mut fields, "level"), "TRACE");
    assert_eq!(take_str(&mut fields, "target"), PARTIAL_TARGET);
    let query_id = take_u64(&mut fields, "query_id");
    assert!(query_id > 0, "query_id must be positive");
    let outcome = take_str(&mut fields, "outcome");
    if let Some(exp) = expected_outcome {
        assert_eq!(outcome, exp, "partial_query outcome mismatch");
    }
    let fallback = fields
        .remove("fallback")
        .map(|v| v.as_str().expect("fallback string").to_owned());
    if let Some(exp_fb) = expected_fallback {
        assert_eq!(
            fallback.as_deref(),
            exp_fb,
            "partial_query fallback mismatch"
        );
    }
    let total_ns = u128::from(take_u64(&mut fields, "total_ns"));
    let mut phase_sum = 0u128;
    if let Some(phases) = expected_phases {
        for &phase in phases {
            phase_sum += u128::from(take_u64(&mut fields, phase));
        }
        if fallback.is_some() {
            phase_sum += u128::from(take_u64(&mut fields, "fallback_ns"));
        } else {
            assert!(
                !fields.contains_key("fallback_ns"),
                "unexpected fallback_ns when fallback is absent"
            );
        }
        assert_eq!(total_ns, phase_sum, "partial_query total_ns != phase sum");
    } else {
        // Warmup records may include transient unavailable retries; still validate allowlist + sum.
        phase_sum += u128::from(take_u64(&mut fields, "plan_ns"));
        for phase in [
            "fanout_ns",
            "inline_ns",
            "wait_ns",
            "collect_ns",
            "merge_ns",
            "fallback_ns",
        ] {
            if let Some(v) = fields.remove(phase) {
                phase_sum += u128::from(v.as_u64().expect("phase u64"));
            }
        }
        assert_eq!(
            total_ns, phase_sum,
            "warmup partial_query total_ns mismatch"
        );
    }
    assert!(
        fields.is_empty(),
        "unexpected partial_query fields: {:?}",
        fields.keys().collect::<Vec<_>>()
    );
    query_id
}

fn check_owners(parent: &Value, owners: Vec<&Value>) {
    if parent["evaluation"] == "product" || parent["verification"] == "no_tickets" {
        assert!(owners.is_empty());
        return;
    }
    let mut expected = BTreeMap::from([(1, 11), (2, 11), (3, 10)]);
    let mut phases = None;
    for event in owners {
        assert_no_sensitive_leaks_in_record(event);
        let mut fields = event.as_object().unwrap().clone();
        assert!(fields.remove("timestamp").is_some_and(|v| v.is_string()));
        assert_eq!(take_str(&mut fields, "level"), "TRACE");
        assert_eq!(take_str(&mut fields, "target"), ORDINARY_TARGET);
        assert_eq!(fields.remove("attempt_id").unwrap(), parent["attempt_id"]);
        let node = take_u64(&mut fields, "node");
        let tablets = expected.remove(&node).expect("duplicate or unknown owner");
        assert_eq!(fields.remove("local").unwrap(), node == 1);
        assert_eq!(take_u64(&mut fields, "read_count"), tablets);
        assert_eq!(take_u64(&mut fields, "verify_tickets"), tablets);
        let route = take_u64(&mut fields, "route_ns");
        let wall = take_u64(&mut fields, "read_wall_ns");
        assert_eq!(*phases.get_or_insert((route, wall)), (route, wall));
        assert!(route + wall <= parent["local_ns"].as_u64().unwrap());
        let read = take_u64(&mut fields, "read_ns");
        assert!(take_u64(&mut fields, "read_offset_ns") + read <= wall);
        if node == 1 {
            assert!(take_u64(&mut fields, "local_permit_ns") <= read);
        }
        let verify = take_u64(&mut fields, "verify_batch_ns");
        assert!(
            take_u64(&mut fields, "verify_offset_ns") + verify
                <= parent["verify_ns"].as_u64().unwrap()
        );
        assert!(
            fields.is_empty(),
            "unexpected ordinary_node fields: {fields:?}"
        );
    }
    assert!(expected.is_empty(), "missing owners: {expected:?}");
}

fn correlate_stage(
    slice: &LogSlice,
    expected_profiles: Option<&[Profile]>,
    seen_attempts: &mut BTreeSet<u64>,
    seen_partials: &mut BTreeSet<u64>,
) -> Vec<(u64, u64)> {
    assert_eq!(
        slice.coordinators.len(),
        slice.partials.len(),
        "coordinator/partial count mismatch: coordinators={} partials={}",
        slice.coordinators.len(),
        slice.partials.len()
    );
    if let Some(profiles) = expected_profiles {
        assert_eq!(
            slice.coordinators.len(),
            profiles.len(),
            "unexpected number of correlated calls in stage"
        );
    }

    // Index partials strictly by query_id; never correlate by line order, adjacency, or duration.
    let mut partials_by_id = BTreeMap::<u64, &Value>::new();
    for event in &slice.partials {
        let query_id = event["query_id"]
            .as_u64()
            .expect("partial_query missing query_id");
        assert!(query_id > 0);
        assert!(
            seen_partials.insert(query_id),
            "duplicate or warmup-reused query_id={query_id}"
        );
        assert!(
            partials_by_id.insert(query_id, event).is_none(),
            "duplicate query_id={query_id} in stage"
        );
    }

    let mut observed_profiles = Vec::with_capacity(slice.coordinators.len());
    let mut linked_ids = Vec::with_capacity(slice.coordinators.len());
    let mut owners = BTreeMap::<u64, Vec<&Value>>::new();
    for event in &slice.owners {
        owners
            .entry(event["attempt_id"].as_u64().unwrap())
            .or_default()
            .push(event);
    }

    for event in &slice.coordinators {
        assert_no_sensitive_leaks_in_record(event);
        let mut fields = event.as_object().unwrap().clone();
        assert!(fields.remove("timestamp").is_some_and(|v| v.is_string()));
        assert_eq!(take_str(&mut fields, "level"), "TRACE");
        assert_eq!(take_str(&mut fields, "target"), QUERY_TARGET);

        let attempt_id = take_u64(&mut fields, "attempt_id");
        let branches = owners.remove(&attempt_id).unwrap_or_default();
        if expected_profiles.is_some() {
            check_owners(event, branches);
        }
        assert!(attempt_id > 0, "attempt_id must be positive");
        assert!(
            seen_attempts.insert(attempt_id),
            "duplicate or warmup-reused attempt_id={attempt_id}"
        );
        let partial_query_id = take_u64(&mut fields, "partial_query_id");
        let partial_event = partials_by_id
            .remove(&partial_query_id)
            .unwrap_or_else(|| {
                panic!(
                    "coordinator attempt_id={attempt_id} referenced unknown or already-claimed partial_query_id={partial_query_id}"
                )
            });

        let partial = take_str(&mut fields, "partial");
        let evaluation = take_str(&mut fields, "evaluation");
        let verification = take_str(&mut fields, "verification");
        let outcome = take_str(&mut fields, "outcome");

        let total_ns = u128::from(take_u64(&mut fields, "total_ns"));
        let mut accounted = u128::from(take_u64(&mut fields, "partial_ns"));

        let expect_local = partial != "failed";
        let expect_encode = evaluation != "unknown";
        let expect_verify = !matches!(verification.as_str(), "not_run" | "no_tickets");
        for (phase, should_exist) in [
            ("local_ns", expect_local),
            ("encode_ns", expect_encode),
            ("verify_ns", expect_verify),
        ] {
            if should_exist {
                accounted += u128::from(take_u64(&mut fields, phase));
            } else {
                assert!(
                    !fields.contains_key(phase),
                    "attempt_id={attempt_id} unexpectedly recorded {phase} when not executed"
                );
            }
        }
        assert!(
            total_ns >= accounted,
            "attempt_id={attempt_id} total_ns={total_ns} < accounted={accounted}"
        );
        assert!(
            fields.is_empty(),
            "unexpected coordinator_query fields: {:?}",
            fields.keys().collect::<Vec<_>>()
        );

        let matched_profile = expected_profiles.map(|_| {
            let (exp_phases, profile) = match (
                partial.as_str(),
                evaluation.as_str(),
                verification.as_str(),
                outcome.as_str(),
            ) {
                ("complete", "product", "passed", "ok") => {
                    (REMOTE_COMPLETE_PHASES, COMPLETE_PRODUCT)
                }
                ("ordinary", "pinned", "passed", "ok") => {
                    (PLAN_ONLY_PHASES, ORDINARY_PLANNER_PINNED)
                }
                ("ineligible", "pinned", "passed", "ok") => (PLAN_ONLY_PHASES, INELIGIBLE_PINNED),
                ("raw", "raw", "passed", "ok") => (REMOTE_DECLINED_PHASES, DECLINED_RAW),
                ("ineligible", "raw", "passed", "ok") => (PLAN_ONLY_PHASES, INELIGIBLE_RAW),
                ("ineligible", "raw", "no_tickets", "ok") => (PLAN_ONLY_PHASES, SCALAR_NO_TICKETS),
                other => panic!("unexpected coordinator_query tuple {other:?}"),
            };
            let pid = parse_and_validate_partial(
                partial_event,
                Some(profile.partial_outcome),
                Some(profile.fallback),
                Some(exp_phases),
            );
            assert_eq!(pid, partial_query_id);
            profile
        });

        if let Some(profile) = matched_profile {
            observed_profiles.push(profile);
        } else {
            let pid = parse_and_validate_partial(partial_event, None, None, None);
            assert_eq!(pid, partial_query_id);
        }
        linked_ids.push((attempt_id, partial_query_id));
    }

    assert!(owners.is_empty(), "ordinary read without a coordinator");
    assert!(
        partials_by_id.is_empty(),
        "unmatched partial_query records left in stage: {:?}",
        partials_by_id.keys().collect::<Vec<_>>()
    );

    if let Some(expected) = expected_profiles {
        let mut expected_sorted = expected.to_vec();
        expected_sorted.sort();
        observed_profiles.sort();
        assert_eq!(
            observed_profiles, expected_sorted,
            "correlated stage profile multiset mismatch"
        );
    }

    linked_ids
}

fn exercise(tracing_enabled: bool) -> BTreeMap<&'static str, QueryResult> {
    let root = tempfile::tempdir().unwrap();
    let credentials = json!([
        {
            "bearer": QUERY_TOKEN,
            "principal": QUERY_PRINCIPAL,
            "grants": [{"route": "large", "access": "read_write"}]
        },
        {
            "bearer": OPS_TOKEN,
            "principal": OPS_PRINCIPAL,
            "grants": [{"route": "*", "access": "read"}]
        }
    ]);
    fs::write(root.path().join("tokens.json"), credentials.to_string()).unwrap();

    let (mut nodes, _, config) = prepare_storage_cluster_named(
        root.path(),
        json!({
            "cluster": "query-timing",
            "require_route_key": true,
            "auth_tokens_file": "tokens.json",
            "route_key_shared_k": {"large": 32},
            "self_monitoring": false
        }),
        3,
        TABLETS,
        |peer| json!(peer),
    );

    // Explicitly override any inherited HOURWING_LOG in both modes; empty falls back to DEFAULT_FILTER.
    let filter = if tracing_enabled {
        ENABLED_LOG_FILTER
    } else {
        ""
    };
    for node in &mut nodes {
        node.start_with_options_and_env(
            &config,
            true,
            &["--log-format", "json"],
            &[("HOURWING_LOG", filter)],
        );
    }
    wait_for_ready_ingresses(&nodes);

    let coordinator = &nodes[0];
    // Confirm strict auth is active before measuring.
    assert_eq!(
        coordinator
            .request("GET", &format!("{ROUTE}/api/v1/query?query=1"), &[], None)
            .unwrap()
            .0,
        401
    );

    write_test_dataset(coordinator);
    let (written_tablets, written_primaries) = verify_confirmed_multi_primary_writes(&nodes);

    // Phase 1: Warmup readiness on coordinator (may emit retries + readiness query trace records).
    let seconds = TIME_MS / 1000;
    wait_for_warmup_readiness(coordinator, seconds);

    let mut seen_attempts = BTreeSet::new();
    let mut seen_partials = BTreeSet::new();
    let warmup_slice = wait_for_log_slice(
        coordinator,
        0,
        usize::from(tracing_enabled),
        usize::from(tracing_enabled),
        "coordinator warmup log watermark",
    );
    if tracing_enabled {
        assert!(!warmup_slice.coordinators.is_empty());
        correlate_stage(&warmup_slice, None, &mut seen_attempts, &mut seen_partials);
    } else {
        assert!(warmup_slice.coordinators.is_empty() && warmup_slice.partials.is_empty());
    }

    // Phase 2 (Stage A): Sequential real queries covering pushdown, ordinary reads, fallbacks, and no-ticket scalar.
    let expr_pushdown = format!("sum(rate({METRIC}[5m]))");
    let expr_grouped = format!("sum by ({LABEL_KEY}) (rate({METRIC}[5m]))");
    let expr_regex_ref = format!(r#"sum(rate({{__name__=~"{METRIC}"}}[5m]))"#);
    let expr_narrow = format!(r#"sum(rate({METRIC}{{id="{ID_PREFIX}0"}}[5m]))"#);
    let expr_declined = format!("sum(rate({NEG_METRIC}[5m]))");
    let expr_raw_ref = format!("sum(rate({NEG_METRIC}[5m])) + 0");
    let expr_scalar = "1";

    let mut results = BTreeMap::new();

    // 1. Instant sum(rate(...)) pushdown.
    let before = metrics_snapshot(coordinator);
    let res_pushdown = run_instant(coordinator, &expr_pushdown, seconds);
    let after = metrics_snapshot(coordinator);
    assert_eq!(after.storage_rate, before.storage_rate + 1);
    assert!(after.partial_bytes > before.partial_bytes);
    assert_eq!(after.raw_bytes, before.raw_bytes);
    results.insert("pushdown_instant", res_pushdown.clone());

    // 2. Grouped instant sum by (group) (rate(...)) pushdown.
    let before = after;
    let res_grouped = run_instant(coordinator, &expr_grouped, seconds);
    let after = metrics_snapshot(coordinator);
    assert_eq!(res_grouped.points.len(), 2);
    assert_eq!(after.storage_rate, before.storage_rate + 1);
    assert!(after.partial_bytes > before.partial_bytes);
    assert_eq!(after.raw_bytes, before.raw_bytes);
    results.insert("pushdown_grouped", res_grouped.clone());

    // 3. Range query sum(rate(...)) pushdown.
    let before = after;
    let res_range = run_range(coordinator, &expr_pushdown, seconds - 60, seconds, 30);
    let after = metrics_snapshot(coordinator);
    assert_eq!(res_range.points.len(), 3);
    assert_eq!(after.storage_rate, before.storage_rate + 1);
    assert!(after.partial_bytes > before.partial_bytes);
    assert_eq!(after.raw_bytes, before.raw_bytes);
    results.insert("pushdown_range", res_range);

    // 4. Ordinary pinned read via regex matcher (ineligible for storage partial; parity vs pushdown).
    let before = after;
    let res_regex = run_instant(coordinator, &expr_regex_ref, seconds);
    let after = metrics_snapshot(coordinator);
    assert_query_results_equal("pushdown vs regex ordinary", &res_pushdown, &res_regex);
    assert_eq!(after.storage_rate, before.storage_rate);
    assert_eq!(after.partial_bytes, before.partial_bytes);
    assert!(after.raw_bytes > before.raw_bytes);
    results.insert("ordinary_regex", res_regex);

    // 5a. Narrow equality pushdown (first call runs storage pushdown and schedules planner trial).
    let before = after;
    let res_narrow_first = run_instant(coordinator, &expr_narrow, seconds);
    let after = metrics_snapshot(coordinator);
    assert_eq!(after.storage_rate, before.storage_rate + 1);
    assert!(after.partial_bytes > before.partial_bytes);
    assert_eq!(after.raw_bytes, before.raw_bytes);
    results.insert("narrow_first", res_narrow_first.clone());

    // 5b. Narrow equality repeat (same coordinator triggers planner bypass -> ordinary pinned read).
    let before = after;
    let res_narrow_bypass = run_instant(coordinator, &expr_narrow, seconds);
    let after = metrics_snapshot(coordinator);
    assert_query_results_equal(
        "narrow pushdown vs planner bypass",
        &res_narrow_first,
        &res_narrow_bypass,
    );
    assert_eq!(after.storage_rate, before.storage_rate);
    assert_eq!(after.partial_bytes, before.partial_bytes);
    assert!(after.raw_bytes > before.raw_bytes);
    assert_eq!(after.sample_raw_plans, before.sample_raw_plans + 1);
    results.insert("narrow_bypass", res_narrow_bypass);

    // 6a. Declined storage pushdown fallback on negative counter series.
    let before = after;
    let res_declined = run_instant(coordinator, &expr_declined, seconds);
    let after = metrics_snapshot(coordinator);
    assert_eq!(after.storage_rate, before.storage_rate);
    assert!(after.raw_bytes > before.raw_bytes);
    results.insert("declined_negative", res_declined.clone());

    // 6b. Ineligible raw evaluator reference (parity vs declined fallback).
    let before = after;
    let res_raw_ref = run_instant(coordinator, &expr_raw_ref, seconds);
    let after = metrics_snapshot(coordinator);
    assert_query_results_equal("declined vs raw evaluator", &res_declined, &res_raw_ref);
    assert_eq!(after.storage_rate, before.storage_rate);
    assert_eq!(after.partial_bytes, before.partial_bytes);
    assert!(after.raw_bytes > before.raw_bytes);
    results.insert("ineligible_raw", res_raw_ref);

    // 7. Scalar without storage tickets (verifies verify_ns is omitted when verification=no_tickets).
    let before = after;
    let res_scalar = run_instant(coordinator, expr_scalar, seconds);
    let after = metrics_snapshot(coordinator);
    assert_eq!(res_scalar.result_type, "scalar");
    assert_eq!(after.storage_rate, before.storage_rate);
    assert_eq!(after.partial_bytes, before.partial_bytes);
    assert_eq!(after.raw_bytes, before.raw_bytes);
    results.insert("scalar_no_tickets", res_scalar);

    let stage_a_expected = [
        COMPLETE_PRODUCT,
        COMPLETE_PRODUCT,
        COMPLETE_PRODUCT,
        INELIGIBLE_PINNED,
        COMPLETE_PRODUCT,
        ORDINARY_PLANNER_PINNED,
        DECLINED_RAW,
        INELIGIBLE_RAW,
        SCALAR_NO_TICKETS,
    ];
    let stage_a_slice = wait_for_log_slice(
        coordinator,
        warmup_slice.total_lines,
        if tracing_enabled {
            stage_a_expected.len()
        } else {
            0
        },
        if tracing_enabled {
            stage_a_expected.len()
        } else {
            0
        },
        "coordinator stage A query logs",
    );
    let stage_a_links = if tracing_enabled {
        correlate_stage(
            &stage_a_slice,
            Some(&stage_a_expected),
            &mut seen_attempts,
            &mut seen_partials,
        )
    } else {
        assert!(stage_a_slice.coordinators.is_empty() && stage_a_slice.partials.is_empty());
        Vec::new()
    };

    // Phase 3 (Stage B): Concurrent burst in the same quiet window and same coordinator process.
    // Verified as an unordered 1-to-1 correlated set (no client-ID tagging exists in logs).
    let concurrent_specs = [
        (expr_pushdown.as_str(), "pushdown_instant"),
        (expr_grouped.as_str(), "pushdown_grouped"),
        (expr_regex_ref.as_str(), "ordinary_regex"),
        (expr_declined.as_str(), "declined_negative"),
    ];
    let barrier = Barrier::new(concurrent_specs.len());
    let concurrent_results: Vec<(&'static str, QueryResult)> = thread::scope(|scope| {
        let handles: Vec<_> = concurrent_specs
            .iter()
            .map(|&(expr, ref_key)| {
                let barrier = &barrier;
                scope.spawn(move || {
                    barrier.wait();
                    (ref_key, run_instant(coordinator, expr, seconds))
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    for (ref_key, res) in &concurrent_results {
        assert_query_results_equal(ref_key, res, &results[*ref_key]);
    }

    let stage_b_expected = [
        COMPLETE_PRODUCT,
        COMPLETE_PRODUCT,
        INELIGIBLE_PINNED,
        DECLINED_RAW,
    ];
    let stage_b_slice = wait_for_log_slice(
        coordinator,
        stage_a_slice.total_lines,
        if tracing_enabled {
            stage_b_expected.len()
        } else {
            0
        },
        if tracing_enabled {
            stage_b_expected.len()
        } else {
            0
        },
        "coordinator stage B concurrent query logs",
    );
    let stage_b_links = if tracing_enabled {
        correlate_stage(
            &stage_b_slice,
            Some(&stage_b_expected),
            &mut seen_attempts,
            &mut seen_partials,
        )
    } else {
        assert!(stage_b_slice.coordinators.is_empty() && stage_b_slice.partials.is_empty());
        Vec::new()
    };

    // A bare instant selector returns one point but still reads all shared tablets.
    let expr = format!(r#"{METRIC}{{{LABEL_KEY}="{LABEL_VAL_A}",id="{ID_PREFIX}0"}}"#);
    let point = run_instant(coordinator, &expr, seconds);
    assert_eq!(point.points.len(), 1);
    assert_eq!(point.points.values().next(), Some(&20.0));
    results.insert("ordinary_point", point);
    if tracing_enabled {
        let slice = wait_for_log_slice(
            coordinator,
            stage_b_slice.total_lines,
            1,
            1,
            "ordinary point",
        );
        let links = correlate_stage(
            &slice,
            Some(&[INELIGIBLE_RAW]),
            &mut seen_attempts,
            &mut seen_partials,
        );
        eprintln!("ordinary_point links={links:?}");
    }

    // Single-process boundary and zero-leak verification across all three nodes.
    for node in &nodes {
        let full = wait_for_log_slice(node, 0, 0, 0, "complete node first.log");
        assert!(
            full.listening,
            "missing JSON listener log on node {}",
            node.id
        );
        if !tracing_enabled || node.id != coordinator.id {
            assert!(
                full.coordinators.is_empty() && full.partials.is_empty() && full.owners.is_empty(),
                "unexpected query trace records on node {} (tracing_enabled={tracing_enabled}): coordinators={} partials={}",
                node.id,
                full.coordinators.len(),
                full.partials.len()
            );
        }
        assert_no_sensitive_leaks_in_full_log(node);
    }

    eprintln!(
        "query_timing mode={} written_tablets={} primaries={:?} warmup_pairs={} stage_a_links={:?} stage_b_links={:?}",
        if tracing_enabled { "enabled" } else { "disabled" },
        written_tablets.len(),
        written_primaries,
        warmup_slice.coordinators.len(),
        stage_a_links,
        stage_b_links,
    );
    results
}

#[test]
fn multi_primary_query_timing_correlates_partials_and_matches_disabled_control() {
    let disabled = exercise(false);
    let enabled = exercise(true);
    assert_eq!(disabled.len(), enabled.len());
    for (name, expected) in &disabled {
        assert_query_results_equal(name, &enabled[*name], expected);
    }
}
