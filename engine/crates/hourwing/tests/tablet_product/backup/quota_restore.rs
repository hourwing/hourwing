// SPDX-License-Identifier: Apache-2.0
//! v1.0 integration test (item 241): verify that after a V2 online consistent backup cut and
//! fresh-CA isolated restore, already-confirmed active series keep occupying their original
//! exact-product (`scopes`) and shared-namespace (`tenants`) `max_active_series` quotas
//! (`HOURWING-PLAN.md` §2.1, `docs/configuration.md` §4).
//!
//! Coverage & verification structure:
//! - Uses one real local three-process RF=2 cluster (`prepare_storage_cluster_named`, `tablets = 4`,
//!   `route_key_shared_k = 32` for all five test routes so every route evenly spans all four
//!   1,024-slot reachable shards).
//! - Explicitly separates:
//!   1. Exact RouteKey cap (`prod:cap`: `max_active_series = 4`, `shard_limit = 1` per tablet)
//!      filled globally across all 4 tablets before the cut;
//!   2. Same-namespace headroom sibling (`prod:room`: `max_active_series = 16`, `shard_limit = 4`
//!      per tablet) proving exact-RouteKey isolation and post-restore headroom writability;
//!   3. Shared namespace cap (`tenants["ns"]`: `max_active_series = 8`, `shard_limit = 2` per
//!      tablet) shared by two sibling products (`ns:alpha` and `ns:beta`, each given explicit high
//!      per-product `max_active_series = 64`), filled globally (`1 alpha + 1 beta` per tablet)
//!      before the cut;
//!   4. Partially filled product (`skew:part`: `max_active_series = 4`, `shard_limit = 1` per
//!      tablet) with only 1 of 4 tablets filled pre-cut so both source and restored clusters
//!      explicitly distinguish per-shard conservative rejection from true global exhaustion.
//! - Restored rate buckets start empty. Require enough reported uptime for the first token on
//!   each shard before probing active limits. A rate or burst rejection still fails the test.
//! - Uses single-series real-timestamp (`SystemTime::now()`) Remote Write POSTs throughout (no
//!   empty routes, no empty requests, no fixed sleeps), routes actively via live `raft.routes`
//!   `ScopeId` + `select_shared_macro_subset` + `route_shared_slot`, and runs one real V2 backup
//!   pipeline (`ExportedCut::take`, `online.py assemble`, `verify`, `hourwing backup-inspect`,
//!   `cleanup`, `stop_source`, `issue_fresh_ca`, `online.py restore`, `assert_isolated_tls`,
//!   `start_restored`) while preserving original `cluster.json` verbatim.
//! - On the restored cluster, first verifies the full pre-cut confirmed ledger point-by-point via
//!   raw `/api/v1/export` and `/api/v1/status/cardinality` across all three ingresses (proving
//!   zero missing pre-cut points, zero rejected series, and zero leaked post-cut writes), then
//!   verifies that replaying existing restored identities at new millisecond timestamps genuinely
//!   lands new samples without double-charging quota, extra identities are rejected by the right
//!   `active_series` target with zero landed points, and headroom controls succeed.
//!
//! Scope boundaries:
//! - Local single-machine three-process loopback functional regression under cluster version 1
//!   static conservative shard budgeting only.
//! - Does NOT claim A1 dynamic quota borrowing, cross-host fault domains, or formal gate passage.

use super::*;
use hourwing_tablet_contract::{DEFAULT_MACRO_SEGMENTS, SLOTS_PER_GROUP, SLOTS_PER_MACRO_SEGMENT};

const TABLETS: u16 = 4;
const CUT_ID: &str = "v2-quota-restore-cut-1";
const METRIC: &str = "quota_restore_probe";

const PROD_CAP: &str = "prod:cap";
const PROD_ROOM: &str = "prod:room";
const NS_NAME: &str = "ns";
const NS_ALPHA: &str = "ns:alpha";
const NS_BETA: &str = "ns:beta";
const SKEW_PART: &str = "skew:part";

const ALL_ROUTES: [&str; 5] = [PROD_CAP, PROD_ROOM, NS_ALPHA, NS_BETA, SKEW_PART];

const PROD_CAP_LIMIT: u64 = 4;
const PROD_CAP_SHARD: u64 = 1;
const PROD_ROOM_LIMIT: u64 = 16;
const NS_LIMIT: u64 = 8;
const NS_SHARD: u64 = 2;
const NS_PRODUCT_LIMIT: u64 = 64;
const SKEW_PART_LIMIT: u64 = 4;
const SKEW_PART_SHARD: u64 = 1;

const HEADROOM_BURST: u64 = 400;
const HEADROOM_RATE_PER_HOUR: u64 = 4_000;

/// Per-route exact confirmed sample ledger: `id -> Vec<(timestamp_ms, value)>`.
type RouteLedger = BTreeMap<String, Vec<(i64, f64)>>;
/// Multi-route confirmed ledger: `route_key -> RouteLedger`.
type ClusterLedger = BTreeMap<&'static str, RouteLedger>;

struct TsClock {
    last_ms: i64,
}

impl TsClock {
    fn new() -> Self {
        Self {
            last_ms: now_ms().saturating_sub(1),
        }
    }

    fn next_ms(&mut self) -> i64 {
        let ts = now_ms().max(self.last_ms + 1);
        self.last_ms = ts;
        ts
    }

    fn advance_phase(&mut self) {
        self.last_ms = now_ms().max(self.last_ms + 50);
    }
}

struct IdGen {
    next: u64,
}

impl IdGen {
    fn new() -> Self {
        Self { next: 1 }
    }

    fn next_any(&mut self, prefix: &str) -> String {
        let id = format!("{prefix}-{}", self.next);
        self.next += 1;
        id
    }

    fn pick_for_tablet(
        &mut self,
        tablets: &[Value],
        scope: ScopeId,
        target_tablet: u64,
        prefix: &str,
    ) -> String {
        assert!((1..=u64::from(TABLETS)).contains(&target_tablet));
        for _ in 0..1024 {
            let candidate = self.next_any(prefix);
            if tablet_for_series(tablets, scope, &candidate) == target_tablet {
                return candidate;
            }
        }
        panic!(
            "failed to pick series id targeting tablet {target_tablet} for scope={scope:?} prefix={prefix}"
        );
    }
}

struct ClusterView {
    leader: u64,
    tablets: Vec<Value>,
    primaries: BTreeMap<u64, u64>,
    routes: BTreeMap<String, ScopeId>,
}

#[derive(Clone, Copy)]
enum ActiveQuotaTarget {
    Product {
        route_key: &'static str,
        cluster_limit: u64,
        shard_limit: u64,
    },
    Namespace {
        namespace: &'static str,
        route_key: &'static str,
        forbidden_sibling: &'static str,
        cluster_limit: u64,
        shard_limit: u64,
    },
}

#[derive(Clone, Copy)]
struct ExpectedCounts {
    prod_cap: u64,
    prod_room: u64,
    ns_alpha: u64,
    ns_beta: u64,
    skew_part: u64,
    new_series_in_window: u64,
}

fn now_ms() -> i64 {
    i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock after UNIX_EPOCH")
            .as_millis(),
    )
    .expect("wall clock fits in i64")
}

fn cluster_status(node: &Node) -> std::io::Result<Value> {
    let (code, body) = node.http("GET", "/api/v1/status/cluster", &[])?;
    if code != 200 {
        return Err(std::io::Error::other(format!(
            "GET /api/v1/status/cluster on node {} returned HTTP {code}: {}",
            node.id,
            String::from_utf8_lossy(&body)
        )));
    }
    let parsed: Value = serde_json::from_slice(&body)
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
    if parsed["status"] != "success" {
        return Err(std::io::Error::other(format!(
            "unexpected /api/v1/status/cluster payload on node {}: {parsed}",
            node.id
        )));
    }
    Ok(parsed["data"].clone())
}

fn wait_for_converged_cluster(
    nodes: &[Node],
    required_routes: &[&str],
    min_uptime_seconds: u64,
    label: &str,
) -> ClusterView {
    assert_eq!(nodes.len(), 3);
    let expected_slots = u64::from(SLOTS_PER_GROUP / TABLETS);
    eventually(label, || {
        let statuses: Vec<Value> = nodes
            .iter()
            .map(|n| n.status().ok())
            .collect::<Option<_>>()?;
        let leader = statuses[0]["raft"]["leader"].as_u64()?;
        if !(1..=3).contains(&leader) {
            return None;
        }
        let term = statuses[0]["raft"]["term"].as_u64()?;
        let catalog_version = statuses[0]["raft"]["catalog_version"].as_u64()?;
        if catalog_version < 2 {
            return None;
        }
        let ref_routes = &statuses[0]["raft"]["routes"];
        let agreed = statuses.iter().all(|s| {
            s["raft"]["leader"] == leader
                && s["raft"]["term"] == term
                && s["raft"]["catalog_version"] == catalog_version
                && s["raft"]["members"] == json!([1, 2, 3])
                && s["raft"]["storage_nodes"] == json!([1, 2, 3])
                && s["raft"]["removed_nodes"] == json!([])
                && s["raft"]["draining_nodes"] == json!([])
                && s["raft"]["expansion"].is_null()
                && !s["raft"]["applied"].is_null()
                && s["raft"]["applied"] == s["raft"]["committed"]
                && s["raft"]["routes"] == *ref_routes
                && s["storage"]["poisoned"] == false
                && s["storage"]["uptime_seconds"]
                    .as_u64()
                    .is_some_and(|uptime| uptime >= min_uptime_seconds)
        });
        if !agreed {
            return None;
        }

        let mut routes = BTreeMap::new();
        if let Some(map) = ref_routes.as_object() {
            for (k, v) in map {
                let raw_id = u32::try_from(v.as_u64()?).ok()?;
                routes.insert(k.clone(), ScopeId(raw_id));
            }
        }
        if !required_routes.iter().all(|&rk| routes.contains_key(rk)) {
            return None;
        }

        let leader_idx = usize::try_from(leader.checked_sub(1)?).ok()?;
        let view = cluster_status(nodes.get(leader_idx)?).ok()?;
        let raft = &view["raft"];
        if raft["leader"] != leader
            || raft["members"] != json!([1, 2, 3])
            || raft["storage_nodes"] != json!([1, 2, 3])
            || raft["removed_nodes"] != json!([])
            || raft["draining_nodes"] != json!([])
            || !raft["expansion"].is_null()
        {
            return None;
        }

        let node_entries = view["nodes"].as_array()?;
        let all_nodes_healthy = node_entries.len() == 3
            && node_entries.iter().all(|n| {
                n["reachable"] == true
                    && n["healthy"] == true
                    && n["draining"] == false
                    && n["poisoned"] == false
            });
        if !all_nodes_healthy {
            return None;
        }

        let tablets = view["tablets"].as_array()?;
        if tablets.len() != usize::from(TABLETS) {
            return None;
        }
        let mut primaries = BTreeMap::new();
        for t in tablets {
            let tid = t["tablet_id"].as_u64()?;
            let primary_id = t["primary_node"].as_u64()?;
            let secondary_id = t["secondary_node"].as_u64()?;
            let epoch = t["epoch"].as_u64()?;
            let slot_start = t["slot_start"].as_u64()?;
            let slot_end = t["slot_end"].as_u64()?;
            if primary_id == secondary_id
                || slot_end.checked_sub(slot_start)?.checked_add(1)? != expected_slots
                || t["primary_healthy"] != true
                || t["secondary_healthy"] != true
                || t["primary_caught_up"] != true
                || t["secondary_caught_up"] != true
                || t["primary_lease_valid"] != true
            {
                return None;
            }
            let primary_idx = usize::try_from(primary_id.checked_sub(1)?).ok()?;
            let primary_has_tablet = statuses[primary_idx]["storage"]["tablets"]
                .as_array()?
                .iter()
                .any(|r| r["tablet"] == tid && r["role"] == "Primary" && r["epoch"] == epoch);
            let secondary_idx = usize::try_from(secondary_id.checked_sub(1)?).ok()?;
            let secondary_has_tablet = statuses[secondary_idx]["storage"]["tablets"]
                .as_array()?
                .iter()
                .any(|r| r["tablet"] == tid && r["role"] == "Secondary" && r["epoch"] == epoch);
            if !primary_has_tablet || !secondary_has_tablet {
                return None;
            }
            primaries.insert(tid, primary_id);
        }
        if primaries.len() != usize::from(TABLETS) {
            return None;
        }

        Some(ClusterView {
            leader,
            tablets: tablets.clone(),
            primaries,
            routes,
        })
    })
}

fn tablet_for_series(tablets: &[Value], scope: ScopeId, id: &str) -> u64 {
    let subset = select_shared_macro_subset(scope, DEFAULT_MACRO_SEGMENTS, DEFAULT_MACRO_SEGMENTS)
        .expect("k=32 shared macro subset");
    let labels = [
        CanonicalLabel::new("__name__", METRIC).unwrap(),
        CanonicalLabel::new("id", id).unwrap(),
    ];
    let slot = u64::from(
        route_shared_slot(
            scope,
            &encode_canonical_label_bytes(&labels),
            &subset,
            SLOTS_PER_MACRO_SEGMENT,
        )
        .expect("route shared slot")
        .0,
    );
    tablets
        .iter()
        .find(|t| {
            let start = t["slot_start"].as_u64().unwrap();
            let end = t["slot_end"].as_u64().unwrap();
            (start..=end).contains(&slot)
        })
        .and_then(|t| t["tablet_id"].as_u64())
        .unwrap_or_else(|| panic!("no tablet covers slot {slot} in {tablets:?}"))
}

fn forwarding_ingress(nodes: &[Node], primary_node: u64) -> &Node {
    let ingress = &nodes[(primary_node as usize) % nodes.len()];
    assert_ne!(
        ingress.id, primary_node,
        "forwarding ingress must differ from primary node-{primary_node}"
    );
    ingress
}

fn record_sample(
    ledger: &mut ClusterLedger,
    route_key: &'static str,
    id: &str,
    ts_ms: i64,
    val: f64,
) {
    let samples = ledger
        .entry(route_key)
        .or_default()
        .entry(id.to_owned())
        .or_default();
    if let Some(&(prev_ts, _)) = samples.last() {
        assert!(
            ts_ms > prev_ts,
            "timestamps on {route_key} id={id} must strictly increase ({ts_ms} <= {prev_ts})"
        );
    }
    samples.push((ts_ms, val));
}

fn write_single_ok(
    node: &Node,
    route_key: &'static str,
    id: &str,
    ts_ms: i64,
    val: f64,
    ledger: &mut ClusterLedger,
    label: &str,
) {
    let route = format!("/r/{route_key}");
    let (status, body) = after_takeover(label, || push(node, &route, &[(METRIC, id, ts_ms, val)]));
    assert_eq!(
        status,
        204,
        "{label}: expected HTTP 204 for {route_key} id={id} ts={ts_ms} via node {}, got HTTP {status}: {}",
        node.id,
        String::from_utf8_lossy(&body)
    );
    record_sample(ledger, route_key, id, ts_ms, val);
}

#[allow(clippy::too_many_arguments)]
fn write_single_expect_active_429(
    node: &Node,
    target: ActiveQuotaTarget,
    expected_primary: u64,
    id: &str,
    ts_ms: i64,
    val: f64,
    rejected_ids: &mut BTreeMap<&'static str, BTreeSet<String>>,
    label: &str,
) {
    let (route_key, cluster_limit, shard_limit) = match target {
        ActiveQuotaTarget::Product {
            route_key,
            cluster_limit,
            shard_limit,
        }
        | ActiveQuotaTarget::Namespace {
            route_key,
            cluster_limit,
            shard_limit,
            ..
        } => (route_key, cluster_limit, shard_limit),
    };
    let route = format!("/r/{route_key}");
    let (status, body) = after_takeover(label, || push(node, &route, &[(METRIC, id, ts_ms, val)]));
    let msg = String::from_utf8_lossy(&body);
    assert_eq!(
        status, 429,
        "{label}: expected HTTP 429 for {route_key} id={id} via node {}, got HTTP {status}: {msg}",
        node.id
    );
    assert!(
        !msg.contains("new_series_rate"),
        "{label}: active quota check must not be masked by rate/burst rejection: {msg}"
    );
    let expected_quota = format!("active_series (max_active_series={cluster_limit})");
    assert!(
        msg.contains(&expected_quota),
        "{label}: missing {expected_quota:?} in 429 body: {msg}"
    );
    let expected_slice = format!(
        "observed {} > shard_limit {shard_limit} (cluster_limit={cluster_limit})",
        shard_limit + 1
    );
    match target {
        ActiveQuotaTarget::Product { route_key, .. } => {
            let expected_target = format!("on product \"{route_key}\": {expected_slice}");
            assert!(
                msg.contains(&expected_target),
                "{label}: missing {expected_target:?} in 429 body: {msg}"
            );
            assert!(
                !msg.contains("on tenant "),
                "{label}: product quota 429 unexpectedly blamed a tenant: {msg}"
            );
        }
        ActiveQuotaTarget::Namespace {
            namespace,
            route_key,
            forbidden_sibling,
            ..
        } => {
            let expected_target =
                format!("on tenant \"{namespace}\" (product \"{route_key}\"): {expected_slice}");
            assert!(
                msg.contains(&expected_target),
                "{label}: missing {expected_target:?} in 429 body: {msg}"
            );
            assert!(
                !msg.contains(forbidden_sibling),
                "{label}: namespace 429 leaked sibling {forbidden_sibling:?}: {msg}"
            );
        }
    }
    let expected_scope = format!(
        "attribution_scope=local_node(node-{expected_primary}, primary_tablets, window=15m, confirmed_15m="
    );
    assert!(
        msg.contains(&expected_scope),
        "{label}: missing rejecting primary {expected_scope:?} in 429 body: {msg}"
    );
    assert!(
        !msg.contains(id),
        "{label}: 429 body leaked rejected label value {id:?}: {msg}"
    );
    assert!(
        rejected_ids
            .entry(route_key)
            .or_default()
            .insert(id.to_owned()),
        "{label}: duplicate rejected probe id {id:?} for {route_key}"
    );
}

fn export_route_ledger(node: &Node, route_key: &str, stage: &str) -> RouteLedger {
    let qs = form_urlencoded::Serializer::new(String::new())
        .append_pair("match[]", r#"{__name__=~".+"}"#)
        .finish();
    let path = format!("/r/{route_key}/api/v1/export?{qs}");
    let label = format!("{stage} export route={route_key} node={}", node.id);
    let (status, body) = after_takeover(&label, || node.http("GET", &path, &[]));
    assert_eq!(
        status,
        200,
        "{label}: HTTP {status}: {}",
        String::from_utf8_lossy(&body)
    );
    let text = std::str::from_utf8(&body)
        .unwrap_or_else(|err| panic!("{label}: non-UTF-8 export body: {err}"));
    let mut out = RouteLedger::new();
    for line in text.lines() {
        if line.is_empty() {
            continue;
        }
        let row: Value = serde_json::from_str(line)
            .unwrap_or_else(|err| panic!("{label}: invalid JSONL line {line:?}: {err}"));
        let metric = row["metric"]
            .as_object()
            .unwrap_or_else(|| panic!("{label}: missing metric object: {row}"));
        assert_eq!(
            metric.len(),
            2,
            "{label}: unexpected label set in exported series: {row}"
        );
        assert_eq!(
            metric.get("__name__").and_then(Value::as_str),
            Some(METRIC),
            "{label}: unexpected metric name in export: {row}"
        );
        let id = metric
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or_else(|| panic!("{label}: missing id label in export: {row}"))
            .to_owned();
        let timestamps: Vec<i64> = row["timestamps"]
            .as_array()
            .unwrap_or_else(|| panic!("{label}: missing timestamps array: {row}"))
            .iter()
            .map(|v| {
                v.as_i64()
                    .unwrap_or_else(|| panic!("{label}: non-i64 timestamp {v} in {row}"))
            })
            .collect();
        let values: Vec<f64> = row["values"]
            .as_array()
            .unwrap_or_else(|| panic!("{label}: missing values array: {row}"))
            .iter()
            .map(|v| {
                v.as_f64()
                    .unwrap_or_else(|| panic!("{label}: non-f64 value {v} in {row}"))
            })
            .collect();
        assert_eq!(
            timestamps.len(),
            values.len(),
            "{label}: timestamps/values length mismatch in {row}"
        );
        assert!(
            !timestamps.is_empty(),
            "{label}: empty sample list for {id} in {row}"
        );
        let points: Vec<(i64, f64)> = timestamps.into_iter().zip(values).collect();
        assert!(
            out.insert(id.clone(), points).is_none(),
            "{label}: duplicate series {id:?} in export"
        );
    }
    out
}

fn assert_export_matches_ledger(
    nodes: &[Node],
    expected: &ClusterLedger,
    forbidden_ids: &BTreeMap<&'static str, BTreeSet<String>>,
    stage: &str,
) {
    for node in nodes {
        for route_key in ALL_ROUTES {
            let got = export_route_ledger(node, route_key, stage);
            let empty = RouteLedger::new();
            let want = expected.get(route_key).unwrap_or(&empty);
            assert_eq!(
                got.len(),
                want.len(),
                "{stage} node={} route={route_key}: series count mismatch (got={:?}, want={:?})",
                node.id,
                got.keys().collect::<Vec<_>>(),
                want.keys().collect::<Vec<_>>()
            );
            for (id, want_points) in want {
                let got_points = got.get(id).unwrap_or_else(|| {
                    panic!(
                        "{stage} node={} route={route_key}: missing series {id:?}",
                        node.id
                    )
                });
                let got_bits: Vec<(i64, u64)> =
                    got_points.iter().map(|&(t, v)| (t, v.to_bits())).collect();
                let want_bits: Vec<(i64, u64)> =
                    want_points.iter().map(|&(t, v)| (t, v.to_bits())).collect();
                assert_eq!(
                    got_bits, want_bits,
                    "{stage} node={} route={route_key} id={id}: sample mismatch (got={got_points:?}, want={want_points:?})",
                    node.id
                );
            }
            if let Some(forbidden) = forbidden_ids.get(route_key) {
                for bad_id in forbidden {
                    assert!(
                        !got.contains_key(bad_id),
                        "{stage} node={} route={route_key}: forbidden id {bad_id:?} leaked into export: {:?}",
                        node.id,
                        got.get(bad_id)
                    );
                }
            }
        }
    }
}

fn assert_cardinality_status(nodes: &[Node], expected: ExpectedCounts, stage: &str) {
    let total_expected = expected.prod_cap
        + expected.prod_room
        + expected.ns_alpha
        + expected.ns_beta
        + expected.skew_part;
    for node in nodes {
        let label = format!("{stage} cardinality status node={}", node.id);
        let data = eventually(&label, || {
            let (status, body) = node
                .http("GET", "/api/v1/status/cardinality?window=15m&limit=20", &[])
                .ok()?;
            if status == 503 {
                return None;
            }
            assert_eq!(
                status,
                200,
                "{label}: HTTP {status}: {}",
                String::from_utf8_lossy(&body)
            );
            let payload: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(payload["status"], "success", "{label}: {payload}");
            let data = payload["data"].clone();
            if data["partial"] == true {
                return None;
            }
            Some(data)
        });
        assert_eq!(data["enabled"], true, "{label}: {data}");
        assert_eq!(data["partial"], false, "{label}: {data}");
        assert_eq!(
            data["totals"]["active_series"], total_expected,
            "{label}: {data}"
        );
        assert_eq!(
            data["totals"]["new_series_in_window"], expected.new_series_in_window,
            "{label}: {data}"
        );

        let check_product = |product: &str, active: u64, max_active: u64| {
            let row = data["top_products"]
                .as_array()
                .unwrap()
                .iter()
                .find(|r| r["product"] == product)
                .unwrap_or_else(|| panic!("{label}: missing product {product:?} in {data}"));
            assert_eq!(row["active_series"], active, "{label}: {row}");
            assert_eq!(
                row["quota"]["max_active_series"], max_active,
                "{label}: {row}"
            );
            assert_eq!(
                row["quota"]["new_series_burst"], HEADROOM_BURST,
                "{label}: {row}"
            );
            assert_eq!(
                row["quota"]["max_new_series_per_hour"], HEADROOM_RATE_PER_HOUR,
                "{label}: {row}"
            );
        };
        check_product(PROD_CAP, expected.prod_cap, PROD_CAP_LIMIT);
        check_product(PROD_ROOM, expected.prod_room, PROD_ROOM_LIMIT);
        check_product(NS_ALPHA, expected.ns_alpha, NS_PRODUCT_LIMIT);
        check_product(NS_BETA, expected.ns_beta, NS_PRODUCT_LIMIT);
        check_product(SKEW_PART, expected.skew_part, SKEW_PART_LIMIT);

        let check_tenant = |tenant: &str, active: u64, expected_quota: Option<u64>| {
            let row = data["top_tenants"]
                .as_array()
                .unwrap()
                .iter()
                .find(|r| r["tenant"] == tenant)
                .unwrap_or_else(|| panic!("{label}: missing tenant {tenant:?} in {data}"));
            assert_eq!(row["active_series"], active, "{label}: {row}");
            if let Some(max_active) = expected_quota {
                assert_eq!(
                    row["quota"]["max_active_series"], max_active,
                    "{label}: {row}"
                );
                assert_eq!(
                    row["quota"]["new_series_burst"], HEADROOM_BURST,
                    "{label}: {row}"
                );
                assert_eq!(
                    row["quota"]["max_new_series_per_hour"], HEADROOM_RATE_PER_HOUR,
                    "{label}: {row}"
                );
            }
        };
        check_tenant("prod", expected.prod_cap + expected.prod_room, None);
        check_tenant(
            NS_NAME,
            expected.ns_alpha + expected.ns_beta,
            Some(NS_LIMIT),
        );
        check_tenant("skew", expected.skew_part, None);
    }
}

#[test]
fn v2_backup_fresh_ca_restore_preserves_product_and_namespace_active_quotas() {
    let started = Instant::now();
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();

    let quota_limits = |max_active: u64| {
        json!({
            "max_active_series": max_active,
            "new_series_burst": HEADROOM_BURST,
            "max_new_series_per_hour": HEADROOM_RATE_PER_HOUR,
        })
    };
    let manifest = json!({
        "cluster": "v2-quota-restore",
        "route_key_shared_k": {
            (PROD_CAP): 32,
            (PROD_ROOM): 32,
            (NS_ALPHA): 32,
            (NS_BETA): 32,
            (SKEW_PART): 32,
        },
        "cardinality_quotas": {
            "scopes": {
                (PROD_CAP): quota_limits(PROD_CAP_LIMIT),
                (PROD_ROOM): quota_limits(PROD_ROOM_LIMIT),
                (NS_ALPHA): quota_limits(NS_PRODUCT_LIMIT),
                (NS_BETA): quota_limits(NS_PRODUCT_LIMIT),
                (SKEW_PART): quota_limits(SKEW_PART_LIMIT),
            },
            "tenants": {
                (NS_NAME): quota_limits(NS_LIMIT),
            },
        },
    });

    let (mut nodes, source_tls, config) =
        prepare_storage_cluster_named(root, manifest, 3, TABLETS, |peer| json!(peer));
    let source_config_bytes = fs::read(&config).unwrap();
    let source_config_json: Value = serde_json::from_slice(&source_config_bytes).unwrap();
    for node in &mut nodes {
        node.start(&config, true);
    }
    wait_for_ready_ingresses(&nodes);
    let initial = wait_for_converged_cluster(&nodes, &[], 0, "initial 3-node source convergence");
    wait_for_dual_coverage(
        &nodes[(initial.leader - 1) as usize],
        "initial RF=2 dual coverage",
    );

    let mut clock = TsClock::new();
    let mut ids = IdGen::new();
    let mut pre_cut_ledger = ClusterLedger::new();
    let mut rejected_ids: BTreeMap<&'static str, BTreeSet<String>> = BTreeMap::new();

    // 1. Register each route with a real single-series write (no empty requests) and learn the
    //    authoritative ScopeIds from Raft state across all three nodes.
    let mut boot_ids: BTreeMap<&'static str, String> = BTreeMap::new();
    for (idx, &route_key) in ALL_ROUTES.iter().enumerate() {
        let id = ids.next_any("boot");
        let ts = clock.next_ms();
        let val = (idx as f64) + 1.25;
        write_single_ok(
            &nodes[idx % 3],
            route_key,
            &id,
            ts,
            val,
            &mut pre_cut_ledger,
            &format!("bootstrap real series for {route_key}"),
        );
        boot_ids.insert(route_key, id);
    }

    let source_view = wait_for_converged_cluster(
        &nodes,
        &ALL_ROUTES,
        0,
        "all five RouteKeys replicated across source cluster",
    );
    let source_routes = source_view.routes;
    let source_tablets = source_view.tablets;
    let source_primaries = source_view.primaries;

    // 2. Fill exact product cap (`prod:cap`, max_active_series=4, shard_limit=1/tablet):
    //    first prove single-shard conservative rejection while 3 tablets still have headroom,
    //    then fill all remaining shards and verify true global exhaustion across tablets 1..=4.
    let prod_cap_scope = source_routes[PROD_CAP];
    let prod_cap_boot_id = boot_ids[PROD_CAP].clone();
    let prod_cap_t0 = tablet_for_series(&source_tablets, prod_cap_scope, &prod_cap_boot_id);
    let mut prod_cap_ids: BTreeMap<u64, String> = BTreeMap::from([(prod_cap_t0, prod_cap_boot_id)]);

    let prod_cap_target = ActiveQuotaTarget::Product {
        route_key: PROD_CAP,
        cluster_limit: PROD_CAP_LIMIT,
        shard_limit: PROD_CAP_SHARD,
    };
    let prod_cap_shard_probe =
        ids.pick_for_tablet(&source_tablets, prod_cap_scope, prod_cap_t0, "pcap-sh");
    write_single_expect_active_429(
        forwarding_ingress(&nodes, source_primaries[&prod_cap_t0]),
        prod_cap_target,
        source_primaries[&prod_cap_t0],
        &prod_cap_shard_probe,
        clock.next_ms(),
        901.0,
        &mut rejected_ids,
        "source prod:cap conservative single-shard 429 before filling remaining shards",
    );

    for tid in 1..=u64::from(TABLETS) {
        if prod_cap_ids.contains_key(&tid) {
            continue;
        }
        let id = ids.pick_for_tablet(&source_tablets, prod_cap_scope, tid, "pcap");
        write_single_ok(
            &nodes[(tid as usize) % 3],
            PROD_CAP,
            &id,
            clock.next_ms(),
            10.0 + (tid as f64) + 0.25,
            &mut pre_cut_ledger,
            &format!(
                "source prod:cap fill tablet {tid} while tablet {prod_cap_t0} is already full"
            ),
        );
        prod_cap_ids.insert(tid, id);
    }
    assert_eq!(prod_cap_ids.len(), usize::from(TABLETS));
    for tid in 1..=u64::from(TABLETS) {
        let probe = ids.pick_for_tablet(&source_tablets, prod_cap_scope, tid, "pcap-full");
        write_single_expect_active_429(
            forwarding_ingress(&nodes, source_primaries[&tid]),
            prod_cap_target,
            source_primaries[&tid],
            &probe,
            clock.next_ms(),
            902.0 + (tid as f64),
            &mut rejected_ids,
            &format!("source prod:cap global exhaustion tablet {tid}"),
        );
    }

    // 3. Fill shared namespace cap (`tenants["ns"]`, max_active_series=8, shard_limit=2/tablet)
    //    across sibling products `ns:alpha` and `ns:beta` (1 alpha + 1 beta on every tablet):
    //    first fill `alpha_t0` to 2/2 and prove per-shard namespace 429 (without sibling leak)
    //    while other tablets remain open, then fill all 4 tablets to 8/8 and probe every tablet.
    let ns_alpha_scope = source_routes[NS_ALPHA];
    let ns_beta_scope = source_routes[NS_BETA];
    let alpha_boot_id = boot_ids[NS_ALPHA].clone();
    let beta_boot_id = boot_ids[NS_BETA].clone();
    let alpha_t0 = tablet_for_series(&source_tablets, ns_alpha_scope, &alpha_boot_id);
    let beta_t0 = tablet_for_series(&source_tablets, ns_beta_scope, &beta_boot_id);
    let mut ns_alpha_ids: BTreeMap<u64, String> = BTreeMap::from([(alpha_t0, alpha_boot_id)]);
    let mut ns_beta_ids: BTreeMap<u64, String> = BTreeMap::from([(beta_t0, beta_boot_id)]);

    ns_beta_ids.entry(alpha_t0).or_insert_with(|| {
        let id = ids.pick_for_tablet(&source_tablets, ns_beta_scope, alpha_t0, "nsb");
        write_single_ok(
            &nodes[(alpha_t0 as usize) % 3],
            NS_BETA,
            &id,
            clock.next_ms(),
            20.0 + (alpha_t0 as f64) + 0.5,
            &mut pre_cut_ledger,
            &format!("source ns:beta fill shard {alpha_t0} to pair with ns:alpha"),
        );
        id
    });

    let ns_alpha_target = ActiveQuotaTarget::Namespace {
        namespace: NS_NAME,
        route_key: NS_ALPHA,
        forbidden_sibling: "beta",
        cluster_limit: NS_LIMIT,
        shard_limit: NS_SHARD,
    };
    let ns_beta_target = ActiveQuotaTarget::Namespace {
        namespace: NS_NAME,
        route_key: NS_BETA,
        forbidden_sibling: "alpha",
        cluster_limit: NS_LIMIT,
        shard_limit: NS_SHARD,
    };

    for (scope, target, prefix) in [
        (ns_alpha_scope, ns_alpha_target, "nsa-sh"),
        (ns_beta_scope, ns_beta_target, "nsb-sh"),
    ] {
        let probe = ids.pick_for_tablet(&source_tablets, scope, alpha_t0, prefix);
        write_single_expect_active_429(
            forwarding_ingress(&nodes, source_primaries[&alpha_t0]),
            target,
            source_primaries[&alpha_t0],
            &probe,
            clock.next_ms(),
            910.0,
            &mut rejected_ids,
            &format!("source ns conservative single-shard 429 ({prefix}) before global fill"),
        );
    }

    for tid in 1..=u64::from(TABLETS) {
        ns_alpha_ids.entry(tid).or_insert_with(|| {
            let id = ids.pick_for_tablet(&source_tablets, ns_alpha_scope, tid, "nsa");
            write_single_ok(
                &nodes[(tid as usize) % 3],
                NS_ALPHA,
                &id,
                clock.next_ms(),
                30.0 + (tid as f64) + 0.25,
                &mut pre_cut_ledger,
                &format!("source ns:alpha fill tablet {tid}"),
            );
            id
        });
        ns_beta_ids.entry(tid).or_insert_with(|| {
            let id = ids.pick_for_tablet(&source_tablets, ns_beta_scope, tid, "nsb");
            write_single_ok(
                &nodes[((tid + 1) as usize) % 3],
                NS_BETA,
                &id,
                clock.next_ms(),
                40.0 + (tid as f64) + 0.5,
                &mut pre_cut_ledger,
                &format!("source ns:beta fill tablet {tid}"),
            );
            id
        });
    }
    assert_eq!(ns_alpha_ids.len(), usize::from(TABLETS));
    assert_eq!(ns_beta_ids.len(), usize::from(TABLETS));

    for tid in 1..=u64::from(TABLETS) {
        for (scope, target, prefix) in [
            (ns_alpha_scope, ns_alpha_target, "nsa-full"),
            (ns_beta_scope, ns_beta_target, "nsb-full"),
        ] {
            let probe = ids.pick_for_tablet(&source_tablets, scope, tid, prefix);
            write_single_expect_active_429(
                forwarding_ingress(&nodes, source_primaries[&tid]),
                target,
                source_primaries[&tid],
                &probe,
                clock.next_ms(),
                920.0 + (tid as f64),
                &mut rejected_ids,
                &format!("source ns global exhaustion ({prefix}) tablet {tid}"),
            );
        }
    }

    // 4. Same-namespace headroom control `prod:room` (1 series on each of the 4 tablets => 4/16).
    let prod_room_scope = source_routes[PROD_ROOM];
    let prod_room_boot_id = boot_ids[PROD_ROOM].clone();
    let prod_room_t0 = tablet_for_series(&source_tablets, prod_room_scope, &prod_room_boot_id);
    let mut prod_room_ids: BTreeMap<u64, String> =
        BTreeMap::from([(prod_room_t0, prod_room_boot_id)]);
    for tid in 1..=u64::from(TABLETS) {
        if prod_room_ids.contains_key(&tid) {
            continue;
        }
        let id = ids.pick_for_tablet(&source_tablets, prod_room_scope, tid, "proom");
        write_single_ok(
            &nodes[(tid as usize) % 3],
            PROD_ROOM,
            &id,
            clock.next_ms(),
            50.0 + (tid as f64) + 0.25,
            &mut pre_cut_ledger,
            &format!("source prod:room pre-cut headroom seed tablet {tid}"),
        );
        prod_room_ids.insert(tid, id);
    }
    assert_eq!(prod_room_ids.len(), usize::from(TABLETS));

    // 5. Partial-shard control `skew:part` (`max_active_series = 4`, `shard_limit = 1`):
    //    keep ONLY `skew_filled_tablet` at 1/1 before the cut, leaving 3 open shards at 0/1.
    let skew_scope = source_routes[SKEW_PART];
    let skew_filled_id = boot_ids[SKEW_PART].clone();
    let skew_filled_tablet = tablet_for_series(&source_tablets, skew_scope, &skew_filled_id);
    let skew_open_tablets: Vec<u64> = (1..=u64::from(TABLETS))
        .filter(|&tid| tid != skew_filled_tablet)
        .collect();
    assert_eq!(skew_open_tablets.len(), 3);
    let skew_post_cut_tablet = skew_open_tablets[0];
    let skew_spare_tablet = skew_open_tablets[1];

    let skew_target = ActiveQuotaTarget::Product {
        route_key: SKEW_PART,
        cluster_limit: SKEW_PART_LIMIT,
        shard_limit: SKEW_PART_SHARD,
    };
    let skew_pre_probe =
        ids.pick_for_tablet(&source_tablets, skew_scope, skew_filled_tablet, "skew-sh");
    write_single_expect_active_429(
        forwarding_ingress(&nodes, source_primaries[&skew_filled_tablet]),
        skew_target,
        source_primaries[&skew_filled_tablet],
        &skew_pre_probe,
        clock.next_ms(),
        930.0,
        &mut rejected_ids,
        "source skew:part conservative 429 on filled tablet",
    );

    let pre_cut_counts = ExpectedCounts {
        prod_cap: 4,
        prod_room: 4,
        ns_alpha: 4,
        ns_beta: 4,
        skew_part: 1,
        new_series_in_window: 17,
    };
    assert_export_matches_ledger(&nodes, &pre_cut_ledger, &rejected_ids, "source-pre-cut");
    assert_cardinality_status(&nodes, pre_cut_counts, "source-pre-cut");

    let source_leader_idx = (source_view.leader - 1) as usize;
    wait_for_dual_coverage(
        &nodes[source_leader_idx],
        "source RF=2 dual coverage before V2 cut",
    );

    // 6. Single real V2 online backup cut, export, assemble, verify, inspect, and cleanup.
    let cut_dir = root.join("v2-cut");
    fs::create_dir(&cut_dir).unwrap();
    let cut = ExportedCut::take(&cut_dir, &nodes, CUT_ID);
    let receipt: Value = serde_json::from_slice(&fs::read(&cut.receipt).unwrap()).unwrap();
    assert_eq!(receipt["format"], "hourwing-online-v2");
    assert_eq!(receipt["cut_id"], CUT_ID);
    assert_eq!(receipt["rf"], 2);
    assert_eq!(receipt["check_passed"], true);
    assert_eq!(receipt["cut_point"]["active_node_ids"], json!([1, 2, 3]));
    let receipt_nodes = receipt["nodes"].as_array().expect("receipt nodes");
    assert_eq!(receipt_nodes.len(), 3, "{receipt}");
    let receipt_ids: BTreeSet<u64> = receipt_nodes
        .iter()
        .map(|entry| {
            assert_eq!(entry["cut_point_sha256"], receipt["cut_point_sha256"]);
            assert!(entry["files"].as_u64().unwrap_or(0) > 0, "{entry}");
            assert!(entry["bytes"].as_u64().unwrap_or(0) > 0, "{entry}");
            entry["node_id"].as_u64().expect("node_id")
        })
        .collect();
    assert_eq!(receipt_ids, BTreeSet::from([1u64, 2, 3]));

    let bin = config.with_file_name("hourwing-test-server");
    let bundle = cut_dir.join("bundle");
    let bundle_sha256 = backup_digest(&mut cut.assemble(&config, &bin, &bundle), "sha256=");
    assert!(
        !bundle.join("data/tls").exists(),
        "V2 backup bundle must never carry source TLS private keys"
    );

    let verified_sha256 = backup_digest(
        online_command("verify")
            .arg("--backup")
            .arg(&bundle)
            .args(["--sha256", &bundle_sha256, "--hourwing-bin"])
            .arg(&bin),
        "sha256=",
    );
    assert_eq!(verified_sha256, bundle_sha256);

    for node in &nodes {
        let mut inspect = Command::new(&bin);
        inspect
            .args(["backup-inspect", "--node-dir"])
            .arg(bundle.join(format!("data/node-{}", node.id)));
        let report: Value = serde_json::from_str(&checked_output(&mut inspect)).unwrap();
        assert_eq!(report["format"], "hourwing-backup-inspect-v2");
        assert_eq!(report["node_id"], node.id);
        assert_eq!(report["cut_point"], receipt["cut_point"]);
        assert_eq!(report["cut_point_sha256"], receipt["cut_point_sha256"]);
    }

    checked_output(&mut cut.cleanup(&bin, &bundle, &bundle_sha256));
    for node in &nodes {
        assert!(
            !node.dir.join("disk/backups-v2").join(CUT_ID).exists(),
            "temporary V2 snapshot was not cleaned up on node {}",
            node.id
        );
    }

    // 7. Post-cut writes on the live source cluster:
    //    - Renewal samples on already-confirmed full-quota identities;
    //    - New post-cut series on headroom `prod:room` and open shard `skew_post_cut_tablet` of
    //      `skew:part` (none of these post-cut points or quota charges may appear after restore).
    clock.advance_phase();
    let mut source_post_cut_ledger = pre_cut_ledger.clone();
    let mut post_cut_only_ids: BTreeMap<&'static str, BTreeSet<String>> = BTreeMap::new();

    write_single_ok(
        &nodes[0],
        PROD_CAP,
        &prod_cap_ids[&1],
        clock.next_ms(),
        101.5,
        &mut source_post_cut_ledger,
        "source post-cut renewal on prod:cap tablet 1",
    );
    write_single_ok(
        &nodes[1],
        NS_ALPHA,
        &ns_alpha_ids[&1],
        clock.next_ms(),
        102.5,
        &mut source_post_cut_ledger,
        "source post-cut renewal on ns:alpha tablet 1",
    );
    write_single_ok(
        &nodes[2],
        NS_BETA,
        &ns_beta_ids[&1],
        clock.next_ms(),
        103.5,
        &mut source_post_cut_ledger,
        "source post-cut renewal on ns:beta tablet 1",
    );
    write_single_ok(
        &nodes[0],
        SKEW_PART,
        &skew_filled_id,
        clock.next_ms(),
        104.5,
        &mut source_post_cut_ledger,
        "source post-cut renewal on skew:part filled tablet",
    );
    write_single_ok(
        &nodes[1],
        PROD_ROOM,
        &prod_room_ids[&1],
        clock.next_ms(),
        105.5,
        &mut source_post_cut_ledger,
        "source post-cut renewal on prod:room tablet 1",
    );

    let post_cut_room_id = ids.pick_for_tablet(&source_tablets, prod_room_scope, 1, "proom-post");
    write_single_ok(
        &nodes[2],
        PROD_ROOM,
        &post_cut_room_id,
        clock.next_ms(),
        106.5,
        &mut source_post_cut_ledger,
        "source post-cut new series on prod:room tablet 1",
    );
    post_cut_only_ids
        .entry(PROD_ROOM)
        .or_default()
        .insert(post_cut_room_id);

    let post_cut_skew_id = ids.pick_for_tablet(
        &source_tablets,
        skew_scope,
        skew_post_cut_tablet,
        "skew-post",
    );
    write_single_ok(
        &nodes[0],
        SKEW_PART,
        &post_cut_skew_id,
        clock.next_ms(),
        107.5,
        &mut source_post_cut_ledger,
        "source post-cut new series on skew:part open tablet",
    );
    post_cut_only_ids
        .entry(SKEW_PART)
        .or_default()
        .insert(post_cut_skew_id);

    let post_cut_skew_probe = ids.pick_for_tablet(
        &source_tablets,
        skew_scope,
        skew_post_cut_tablet,
        "skew-post-rej",
    );
    write_single_expect_active_429(
        forwarding_ingress(&nodes, source_primaries[&skew_post_cut_tablet]),
        skew_target,
        source_primaries[&skew_post_cut_tablet],
        &post_cut_skew_probe,
        clock.next_ms(),
        940.0,
        &mut rejected_ids,
        "source post-cut skew:part 429 confirms post-cut series charged on source",
    );

    assert_export_matches_ledger(
        &nodes,
        &source_post_cut_ledger,
        &rejected_ids,
        "source-post-cut",
    );
    assert_cardinality_status(
        &nodes,
        ExpectedCounts {
            prod_cap: 4,
            prod_room: 5,
            ns_alpha: 4,
            ns_beta: 4,
            skew_part: 2,
            new_series_in_window: 19,
        },
        "source-post-cut",
    );

    let re_verified_sha256 = backup_digest(
        online_command("verify")
            .arg("--backup")
            .arg(&bundle)
            .args(["--sha256", &bundle_sha256, "--hourwing-bin"])
            .arg(&bin),
        "sha256=",
    );
    assert_eq!(re_verified_sha256, bundle_sha256);

    // 8. Stop source cluster, wipe source disks, issue a fresh CA, restore with B2 isolation
    //    preserving the original cluster config, and start the restored cluster.
    stop_source(&mut nodes);
    for node in &nodes {
        fs::remove_dir_all(node.dir.join("disk")).unwrap();
    }

    let fresh_ca = root.join("fresh-ca");
    issue_fresh_ca(&fresh_ca, 3);
    let restored_dir = root.join("restored");
    let restore_sha256 = backup_digest(
        online_command("restore")
            .arg("--backup")
            .arg(&bundle)
            .args(["--sha256", &bundle_sha256, "--out"])
            .arg(&restored_dir)
            .args(["--isolation", "source-stopped", "--new-tls-dir"])
            .arg(&fresh_ca)
            .args(["--hourwing-bin"])
            .arg(&bin),
        "sha256=",
    );
    assert_eq!(restore_sha256, bundle_sha256);
    assert_isolated_tls(&source_tls, &restored_dir);

    let restored_config_bytes = fs::read(restored_dir.join("cluster.json")).unwrap();
    assert_eq!(
        restored_config_bytes, source_config_bytes,
        "restored cluster.json must preserve source manifest verbatim"
    );
    let restored_config_json: Value = serde_json::from_slice(&restored_config_bytes).unwrap();
    assert_eq!(
        restored_config_json["cardinality_quotas"],
        source_config_json["cardinality_quotas"]
    );
    assert_eq!(
        restored_config_json["route_key_shared_k"],
        source_config_json["route_key_shared_k"]
    );

    let restored_nodes = start_restored(&nodes, &bin, &restored_dir, &fresh_ca, &[]);
    wait_for_ready_ingresses(&restored_nodes);
    // Product rate is checked before the namespace active cap. With no primary moves,
    // reported uptime starts after the refill clock and is a lower bound for every shard.
    let shard_rate = HEADROOM_RATE_PER_HOUR / u64::from(TABLETS);
    let first_token_seconds = 3_600_u64.div_ceil(shard_rate);
    let restored_view = wait_for_converged_cluster(
        &restored_nodes,
        &ALL_ROUTES,
        first_token_seconds,
        "restored 3-node fresh-CA convergence and first new-series token per shard",
    );
    for node in &restored_nodes {
        assert!(
            node.status_as(&source_tls).is_err(),
            "restored node {} must reject source CA peer mTLS",
            node.id
        );
        assert!(
            node.status().is_ok(),
            "restored node {} must accept fresh CA peer mTLS",
            node.id
        );
    }
    for route_key in ALL_ROUTES {
        assert_eq!(
            restored_view.routes[route_key], source_routes[route_key],
            "restored RouteKey {route_key:?} lost its original ScopeId"
        );
    }
    let restored_tablets = restored_view.tablets;
    let restored_primaries = restored_view.primaries;

    // 9. FIRST verify the pre-cut confirmed ledger point-by-point on the restored cluster BEFORE
    //    any post-restore write or quota probe: zero missing pre-cut points, zero rejected series,
    //    and zero post-cut points/series leaked from the source cluster.
    let mut restored_forbidden = rejected_ids.clone();
    for (&route_key, post_ids) in &post_cut_only_ids {
        restored_forbidden
            .entry(route_key)
            .or_default()
            .extend(post_ids.iter().cloned());
    }
    assert_export_matches_ledger(
        &restored_nodes,
        &pre_cut_ledger,
        &restored_forbidden,
        "restored-before-writes",
    );
    let recovered_counts = ExpectedCounts {
        new_series_in_window: 0,
        ..pre_cut_counts
    };
    assert_cardinality_status(&restored_nodes, recovered_counts, "restored-before-writes");

    // 10. Post-restore existing-identity renewals at new millisecond timestamps must genuinely
    //     write new points across all full-cap products/namespaces without double-charging quota.
    clock.advance_phase();
    let mut restored_ledger = pre_cut_ledger.clone();
    for tid in 1..=u64::from(TABLETS) {
        write_single_ok(
            &restored_nodes[(tid as usize) % 3],
            PROD_CAP,
            &prod_cap_ids[&tid],
            clock.next_ms(),
            200.0 + (tid as f64) + 0.25,
            &mut restored_ledger,
            &format!("restored prod:cap existing-identity renewal tablet {tid}"),
        );
        write_single_ok(
            &restored_nodes[((tid + 1) as usize) % 3],
            NS_ALPHA,
            &ns_alpha_ids[&tid],
            clock.next_ms(),
            210.0 + (tid as f64) + 0.25,
            &mut restored_ledger,
            &format!("restored ns:alpha existing-identity renewal tablet {tid}"),
        );
        write_single_ok(
            &restored_nodes[((tid + 2) as usize) % 3],
            NS_BETA,
            &ns_beta_ids[&tid],
            clock.next_ms(),
            220.0 + (tid as f64) + 0.25,
            &mut restored_ledger,
            &format!("restored ns:beta existing-identity renewal tablet {tid}"),
        );
    }
    write_single_ok(
        &restored_nodes[0],
        SKEW_PART,
        &skew_filled_id,
        clock.next_ms(),
        230.25,
        &mut restored_ledger,
        "restored skew:part existing-identity renewal on filled tablet",
    );
    write_single_ok(
        &restored_nodes[1],
        PROD_ROOM,
        &prod_room_ids[&1],
        clock.next_ms(),
        231.25,
        &mut restored_ledger,
        "restored prod:room existing-identity renewal on tablet 1",
    );

    assert_export_matches_ledger(
        &restored_nodes,
        &restored_ledger,
        &restored_forbidden,
        "restored-after-renewals",
    );
    assert_cardinality_status(&restored_nodes, recovered_counts, "restored-after-renewals");

    // 11. Extra (new) identities on globally full `prod:cap` (4/4) and shared namespace `ns` (8/8)
    //     MUST be rejected with active_series 429 on EVERY reachable tablet and land zero points.
    for tid in 1..=u64::from(TABLETS) {
        let pcap_extra = ids.pick_for_tablet(&restored_tablets, prod_cap_scope, tid, "pcap-rest");
        write_single_expect_active_429(
            forwarding_ingress(&restored_nodes, restored_primaries[&tid]),
            prod_cap_target,
            restored_primaries[&tid],
            &pcap_extra,
            clock.next_ms(),
            950.0 + (tid as f64),
            &mut restored_forbidden,
            &format!("restored prod:cap extra identity rejected on tablet {tid}"),
        );

        let nsa_extra = ids.pick_for_tablet(&restored_tablets, ns_alpha_scope, tid, "nsa-rest");
        write_single_expect_active_429(
            forwarding_ingress(&restored_nodes, restored_primaries[&tid]),
            ns_alpha_target,
            restored_primaries[&tid],
            &nsa_extra,
            clock.next_ms(),
            960.0 + (tid as f64),
            &mut restored_forbidden,
            &format!("restored ns:alpha extra identity rejected on tablet {tid}"),
        );

        let nsb_extra = ids.pick_for_tablet(&restored_tablets, ns_beta_scope, tid, "nsb-rest");
        write_single_expect_active_429(
            forwarding_ingress(&restored_nodes, restored_primaries[&tid]),
            ns_beta_target,
            restored_primaries[&tid],
            &nsb_extra,
            clock.next_ms(),
            970.0 + (tid as f64),
            &mut restored_forbidden,
            &format!("restored ns:beta extra identity rejected on tablet {tid}"),
        );
    }

    // 12. Per-shard conservative rejection vs open-shard headroom on restored `skew:part`:
    //     - `skew_filled_tablet` remains full (1/1) -> extra identity rejected (429);
    //     - `skew_post_cut_tablet` (filled ONLY post-cut on source) is still open (0/1) on
    //       restored -> fresh identity succeeds (204), then a 2nd fresh identity hits 429;
    //     - `skew_spare_tablet` (never written before) also accepts a fresh identity (204).
    let skew_rest_rej = ids.pick_for_tablet(
        &restored_tablets,
        skew_scope,
        skew_filled_tablet,
        "skew-rest-rej",
    );
    write_single_expect_active_429(
        forwarding_ingress(&restored_nodes, restored_primaries[&skew_filled_tablet]),
        skew_target,
        restored_primaries[&skew_filled_tablet],
        &skew_rest_rej,
        clock.next_ms(),
        980.0,
        &mut restored_forbidden,
        "restored skew:part conservative 429 on pre-cut filled tablet",
    );

    let skew_post_cut_slot_id = ids.pick_for_tablet(
        &restored_tablets,
        skew_scope,
        skew_post_cut_tablet,
        "skew-rest-open1",
    );
    write_single_ok(
        &restored_nodes[0],
        SKEW_PART,
        &skew_post_cut_slot_id,
        clock.next_ms(),
        240.25,
        &mut restored_ledger,
        "restored skew:part fresh identity succeeds on tablet only written post-cut on source",
    );
    let skew_post_cut_slot_rej = ids.pick_for_tablet(
        &restored_tablets,
        skew_scope,
        skew_post_cut_tablet,
        "skew-rest-open1-rej",
    );
    write_single_expect_active_429(
        forwarding_ingress(&restored_nodes, restored_primaries[&skew_post_cut_tablet]),
        skew_target,
        restored_primaries[&skew_post_cut_tablet],
        &skew_post_cut_slot_rej,
        clock.next_ms(),
        981.0,
        &mut restored_forbidden,
        "restored skew:part 2nd identity rejected after filling open shard to 1/1",
    );

    let skew_spare_id = ids.pick_for_tablet(
        &restored_tablets,
        skew_scope,
        skew_spare_tablet,
        "skew-rest-open2",
    );
    write_single_ok(
        &restored_nodes[2],
        SKEW_PART,
        &skew_spare_id,
        clock.next_ms(),
        241.25,
        &mut restored_ledger,
        "restored skew:part fresh identity succeeds on untouched open shard",
    );

    // 13. Sibling headroom control `prod:room` (same namespace `prod` as full `prod:cap`) accepts
    //     fresh post-restore identities on tablets 1 and 2 where `prod:cap` just rejected.
    for tid in [1u64, 2u64] {
        let room_new_id =
            ids.pick_for_tablet(&restored_tablets, prod_room_scope, tid, "proom-rest");
        write_single_ok(
            &restored_nodes[(tid as usize) % 3],
            PROD_ROOM,
            &room_new_id,
            clock.next_ms(),
            250.0 + (tid as f64) + 0.25,
            &mut restored_ledger,
            &format!("restored prod:room headroom new identity on tablet {tid}"),
        );
    }

    // 14. Final full point-by-point export + cardinality reconciliation across all three restored
    //     ingresses: every confirmed pre-cut, renewal, and headroom sample matches bit-for-bit,
    //     and zero rejected or post-cut identities landed.
    assert_export_matches_ledger(
        &restored_nodes,
        &restored_ledger,
        &restored_forbidden,
        "restored-final",
    );
    assert_cardinality_status(
        &restored_nodes,
        ExpectedCounts {
            prod_cap: 4,
            prod_room: 6,
            ns_alpha: 4,
            ns_beta: 4,
            skew_part: 3,
            new_series_in_window: 4,
        },
        "restored-final",
    );

    assert!(
        started.elapsed() < Duration::from_secs(15 * 60),
        "test elapsed {:?} exceeded active/15m window",
        started.elapsed()
    );
}
