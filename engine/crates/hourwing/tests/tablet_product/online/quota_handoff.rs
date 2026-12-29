// SPDX-License-Identifier: Apache-2.0
//! v1.0 integration test (items 245, 254): verify per-product `max_active_series` quota preservation
//! across 3 -> 4 online expansion, primary handoff and same-disk restart (`HOURWING-PLAN.md` §2.1
//! M1-G8, §3 W8(b), `docs/configuration.md` §4).
//!
//! Scope & boundaries:
//! - Single-host multi-process functional regression on real loopback sockets (3 founding storage
//!   voters + dynamically joined 4th storage learner, RF=2, 16 tablets). Does NOT substitute for
//!   six-host M1-G8 acceptance, cross-host fault tolerance, zero-refusal proofs, or performance
//!   claims.
//! - Uses one small cluster, one restricted product route (`quota:handoff`, `route_key_shared_k =
//!   32` so all 16 tablets are equal-weight target shards), and one `max_active_series = 48`
//!   policy (`shard_limit = 3` per tablet, `16 * 3 = 48 == cluster_limit`, leaving default
//!   `new_series_burst` and `max_new_series_per_hour` untouched so rate caps are never tripped).
//! - All 16 target shards are evenly filled to `3/3` (`48/48` cluster-wide) so over-limit probes
//!   on handed-off and retained shards reflect true full-ceiling exhaustion rather than inferring
//!   global exhaustion from a single locally saturated shard.
//! - All four processes stop before any reopens. Only static shard quotas are exercised.

use super::*;
use hourwing_tablet_contract::{DEFAULT_MACRO_SEGMENTS, SLOTS_PER_MACRO_SEGMENT};

#[path = "quota_handoff/restart.rs"]
mod restart;

const QUOTA_ROUTE_KEY: &str = "quota:handoff";
const QUOTA_ROUTE: &str = "/r/quota:handoff";
const METRIC: &str = "quota_handoff_probe";
const SHARD_LIMIT: u64 = 3;
const PRE_SERIES_PER_TABLET: u64 = 2;
const MAX_ACTIVE_SERIES: u64 = TABLETS as u64 * SHARD_LIMIT;

#[derive(Clone, Debug, PartialEq, Eq)]
struct TabletSeriesSet {
    orig_a: String,
    orig_b: String,
    fill_c: String,
    over_old: String,
    over_new: String,
    restart_probes: [String; 2],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct TabletPlacement {
    epoch: u64,
    primary: u64,
    secondary: u64,
}

#[derive(Default)]
struct ConfirmedLedger {
    points: BTreeMap<String, Vec<(i64, u64)>>,
}

impl ConfirmedLedger {
    fn record(&mut self, id: &str, timestamp_ms: i64, value: f64) {
        let entry = self.points.entry(id.to_owned()).or_default();
        assert!(
            entry
                .last()
                .is_none_or(|&(prev_ts, _)| prev_ts < timestamp_ms),
            "non-increasing timestamp {timestamp_ms} for series {id:?}"
        );
        entry.push((timestamp_ms, value.to_bits()));
    }

    fn len(&self) -> usize {
        self.points.len()
    }

    fn latest_at_or_before(&self, id: &str, query_ms: i64) -> Option<(i64, u64)> {
        self.points
            .get(id)?
            .iter()
            .rev()
            .find(|&&(ts_ms, _)| ts_ms <= query_ms)
            .copied()
    }
}

fn scope_shared_subset(scope: ScopeId, state: &Value) -> Vec<u16> {
    let shared_k = u16::try_from(
        state["catalog"]["scope_placements"][scope.0.to_string()]["Shared"]["k"]
            .as_u64()
            .unwrap_or_else(|| {
                panic!(
                    "missing Shared placement width k for scope {}: {}",
                    scope.0, state["catalog"]["scope_placements"]
                )
            }),
    )
    .expect("shared_k fits u16");
    assert_eq!(
        shared_k, DEFAULT_MACRO_SEGMENTS,
        "expected full shared width {DEFAULT_MACRO_SEGMENTS} for {QUOTA_ROUTE_KEY:?}, got {shared_k}"
    );
    select_shared_macro_subset(scope, DEFAULT_MACRO_SEGMENTS, shared_k)
        .expect("select shared macro subset for restricted product scope")
}

/// Deterministically selects distinct series IDs per tablet in `1..=TABLETS` using the real
/// persisted catalog slot ranges and canonical label routing, and asserts that every target tablet
/// owns an identical slot width so `max_active_series = 48` splits cleanly to `shard_limit = 3`.
fn select_tablet_series(scope: ScopeId, state: &Value) -> BTreeMap<u64, TabletSeriesSet> {
    // Three active IDs and two fresh rejection probes per ingress (before and after restart).
    const IDS_PER_TABLET: usize = 7;
    let subset = scope_shared_subset(scope, state);
    let tablets = state["catalog"]["tablets"].as_array().unwrap();
    assert_eq!(tablets.len(), usize::from(TABLETS));
    let expected_slots =
        u64::from(DEFAULT_MACRO_SEGMENTS) * u64::from(SLOTS_PER_MACRO_SEGMENT) / u64::from(TABLETS);
    for tablet in tablets {
        let start = tablet["slot_start"].as_u64().unwrap();
        let end = tablet["slot_end_inclusive"].as_u64().unwrap();
        assert_eq!(
            end - start + 1,
            expected_slots,
            "uneven slot width for tablet {tablet}"
        );
    }

    let mut buckets: BTreeMap<u64, Vec<String>> = BTreeMap::new();
    for idx in 0..100_000usize {
        if buckets.len() == usize::from(TABLETS)
            && buckets.values().all(|ids| ids.len() == IDS_PER_TABLET)
        {
            break;
        }
        let id = format!("s{idx:05}");
        let canonical = [
            CanonicalLabel::new("__name__", METRIC).unwrap(),
            CanonicalLabel::new("id", &id).unwrap(),
        ];
        let slot = route_shared_slot(
            scope,
            &encode_canonical_label_bytes(&canonical),
            &subset,
            SLOTS_PER_MACRO_SEGMENT,
        )
        .unwrap()
        .0;
        let tid = tablets
            .iter()
            .find_map(|tablet| {
                let start = u16::try_from(tablet["slot_start"].as_u64()?).ok()?;
                let end = u16::try_from(tablet["slot_end_inclusive"].as_u64()?).ok()?;
                (start..=end)
                    .contains(&slot)
                    .then(|| tablet["tablet_id"].as_u64())
                    .flatten()
            })
            .unwrap_or_else(|| panic!("no catalog tablet owns slot {slot}"));
        let list = buckets.entry(tid).or_default();
        if list.len() < IDS_PER_TABLET {
            list.push(id);
        }
    }
    assert_eq!(
        buckets.len(),
        usize::from(TABLETS),
        "failed to cover all {TABLETS} tablets"
    );
    buckets
        .into_iter()
        .map(|(tid, mut ids)| {
            assert_eq!(
                ids.len(),
                IDS_PER_TABLET,
                "tablet {tid} got {} IDs",
                ids.len()
            );
            let restart_probes = [ids.pop().unwrap(), ids.pop().unwrap()];
            let over_new = ids.pop().unwrap();
            let over_old = ids.pop().unwrap();
            let fill_c = ids.pop().unwrap();
            let orig_b = ids.pop().unwrap();
            let orig_a = ids.pop().unwrap();
            (
                tid,
                TabletSeriesSet {
                    orig_a,
                    orig_b,
                    fill_c,
                    over_old,
                    over_new,
                    restart_probes,
                },
            )
        })
        .collect()
}

fn catalog_placements(state: &Value) -> BTreeMap<u64, TabletPlacement> {
    let tablets = state["catalog"]["tablets"].as_array().unwrap();
    assert_eq!(tablets.len(), usize::from(TABLETS));
    tablets
        .iter()
        .map(|tablet| {
            let tid = tablet["tablet_id"].as_u64().unwrap();
            let epoch = tablet["epoch"].as_u64().unwrap();
            let primary = tablet["primary"].as_u64().unwrap();
            let secondary = tablet["secondary"].as_u64().unwrap();
            assert_ne!(
                primary, secondary,
                "tablet {tid} primary and secondary share node {primary}"
            );
            (
                tid,
                TabletPlacement {
                    epoch,
                    primary,
                    secondary,
                },
            )
        })
        .collect()
}

struct QuotaJoinPoll<'a> {
    dir: &'a std::ffi::OsStr,
    version: Option<u64>,
    applied: Option<u64>,
    storage_count: Option<usize>,
    expansion_active: bool,
    target: Option<u64>,
    node4_primary: Option<bool>,
}

impl QuotaJoinPoll<'_> {
    fn unmet(&self) -> impl Iterator<Item = &'static str> {
        [
            (self.storage_count != Some(4)).then_some("ready_nodes"),
            self.expansion_active.then_some("finished"),
            (self.node4_primary != Some(true)).then_some("took_primary"),
        ]
        .into_iter()
        .flatten()
    }
}

impl Drop for QuotaJoinPoll<'_> {
    fn drop(&mut self) {
        if thread::panicking() {
            eprintln!(
                "quota_handoff dir={:?} last voter=1 catalog_version={:?} applied={:?} \
                 storage_count={:?} expansion_active={} target={:?} node4_primary={:?} unmet={:?}",
                self.dir,
                self.version,
                self.applied,
                self.storage_count,
                self.expansion_active,
                self.target,
                self.node4_primary,
                self.unmet().collect::<Vec<_>>()
            );
        }
    }
}

fn wait_for_catalog_synced(nodes: &[Node], min_version: u64, expected_storage_nodes: usize) {
    let label = format!(
        "all {expected_storage_nodes} storage nodes synced to catalog_version >= {min_version}"
    );
    eventually(&label, || {
        nodes
            .iter()
            .all(|node| {
                node.status().ok().is_some_and(|status| {
                    status["raft"]["catalog_version"]
                        .as_u64()
                        .is_some_and(|version| version >= min_version)
                        && status["raft"]["storage_nodes"]
                            .as_array()
                            .is_some_and(|members| members.len() == expected_storage_nodes)
                })
            })
            .then_some(())
    });
}

fn verify_dual_replica_watermarks(
    nodes: &[Node],
    state: &Value,
    tablets: &BTreeSet<u64>,
) -> BTreeMap<u64, (u64, u64)> {
    let all_pairs = acknowledged_pairs(nodes);
    let mut replicas: BTreeMap<(u64, String), (u64, u64, u64, u64)> = BTreeMap::new();
    for node in nodes {
        let status = node.status().unwrap();
        assert_eq!(
            status["storage"]["identity_paused"], false,
            "node {} unexpectedly paused for identity paging: {}",
            node.id, status["storage"]
        );
        for tablet in status["storage"]["tablets"].as_array().unwrap() {
            let role = tablet["role"].as_str().unwrap().to_ascii_lowercase();
            if !matches!(role.as_str(), "primary" | "secondary") {
                continue;
            }
            let tid = tablet["tablet"].as_u64().unwrap();
            let epoch = tablet["epoch"].as_u64().unwrap();
            let committed = tablet["committed"].as_u64().unwrap();
            let durable = tablet["durable"].as_u64().unwrap();
            assert!(
                replicas
                    .insert((tid, role), (node.id, epoch, committed, durable))
                    .is_none(),
                "duplicate replica entry for tablet {tid} on node {}",
                node.id
            );
        }
    }
    for &tid in tablets {
        let cat = placement(state, tid);
        let cat_epoch = cat["epoch"].as_u64().unwrap();
        let cat_primary = cat["primary"].as_u64().unwrap();
        let cat_secondary = cat["secondary"].as_u64().unwrap();
        let &(p_node, p_epoch, p_committed, p_durable) = replicas
            .get(&(tid, "primary".to_owned()))
            .unwrap_or_else(|| panic!("missing primary replica for tablet {tid}"));
        let &(s_node, s_epoch, s_committed, s_durable) = replicas
            .get(&(tid, "secondary".to_owned()))
            .unwrap_or_else(|| panic!("missing secondary replica for tablet {tid}"));
        assert_ne!(
            p_node, s_node,
            "tablet {tid} primary and secondary collapsed onto node {p_node}"
        );
        assert_eq!((p_node, s_node), (cat_primary, cat_secondary));
        assert_eq!((p_epoch, s_epoch), (cat_epoch, cat_epoch));
        assert_eq!(p_durable, p_committed);
        assert_eq!(s_durable, s_committed);
        assert_eq!(p_committed, s_committed);
        assert_eq!(all_pairs[&tid], (cat_epoch, p_committed));
    }
    all_pairs
}

fn assert_active_counts(
    nodes: &[Node],
    scope: ScopeId,
    placements: &BTreeMap<u64, TabletPlacement>,
    expected_per_tablet: u64,
    stage: &str,
) {
    let scope_key = scope.0.to_string();
    let mut total = 0u64;
    for node in nodes {
        let status = node.status().unwrap();
        let storage = &status["storage"];
        assert_eq!(
            storage["identity_paused"], false,
            "{stage}: node {} identity_paused must be false",
            node.id
        );
        let expected_primaries =
            placements.values().filter(|p| p.primary == node.id).count() as u64;
        let expected_active = expected_primaries * expected_per_tablet;
        let active = storage["active_series"].as_u64().unwrap();
        assert_eq!(
            active, expected_active,
            "{stage}: node {} active_series={active}, expected {expected_active} ({expected_primaries} primaries * {expected_per_tablet})",
            node.id
        );
        let scope_active = storage["active_series_by_scope"][&scope_key]
            .as_u64()
            .unwrap_or(0);
        assert_eq!(
            scope_active, expected_active,
            "{stage}: node {} active_series_by_scope[{scope_key}]={scope_active}, expected {expected_active}",
            node.id
        );
        total += active;
    }
    assert_eq!(
        total,
        u64::from(TABLETS) * expected_per_tablet,
        "{stage}: cluster total active_series={total}"
    );
}

fn assert_cardinality_status(ingress: &Node, expected_active: u64, stage: &str) {
    let path = format!("{QUOTA_ROUTE}/api/v1/status/cardinality?window=15m&limit=10");
    let (status, body) = ingress
        .http("GET", &path, &[])
        .unwrap_or_else(|err| panic!("{stage}: cardinality status via node {}: {err}", ingress.id));
    assert_eq!(
        status,
        200,
        "{stage} cardinality status via node {}: {}",
        ingress.id,
        String::from_utf8_lossy(&body)
    );
    let payload: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(payload["status"], "success", "{stage}: {payload}");
    let data = &payload["data"];
    assert_eq!(data["enabled"], true, "{stage}: {data}");
    assert_eq!(data["partial"], false, "{stage}: {data}");
    assert_eq!(
        data["totals"]["active_series"].as_u64(),
        Some(expected_active),
        "{stage} via node {}: {data}",
        ingress.id
    );
    let product = data["top_products"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["product"] == QUOTA_ROUTE_KEY)
        .unwrap_or_else(|| panic!("{stage}: missing {QUOTA_ROUTE_KEY} in {data}"));
    assert_eq!(
        product["active_series"].as_u64(),
        Some(expected_active),
        "{stage}: {product}"
    );
    assert_eq!(
        product["quota"]["max_active_series"].as_u64(),
        Some(MAX_ACTIVE_SERIES),
        "{stage}: {product}"
    );
}

fn write_single_ok(
    ingress: &Node,
    id: &str,
    timestamp_ms: i64,
    value: f64,
    ledger: &mut ConfirmedLedger,
    stage: &str,
) {
    let (status, body) = push(ingress, QUOTA_ROUTE, &[(METRIC, id, timestamp_ms, value)])
        .unwrap_or_else(|err| {
            panic!(
                "{stage} write {id} via node {}: transport error: {err}",
                ingress.id
            )
        });
    assert_eq!(
        status,
        204,
        "{stage} write {id} via node {} expected HTTP 204, got {status}: {}",
        ingress.id,
        String::from_utf8_lossy(&body)
    );
    ledger.record(id, timestamp_ms, value);
}

/// Asserts that a single-series write fails strictly with HTTP 429 from the original product
/// `max_active_series` policy on `expected_primary`, explicitly distinguishing active-series
/// exhaustion from `new_series_rate`, identity-paging recovery pauses, and 503 unavailability.
fn write_single_expect_active_429(
    ingress: &Node,
    id: &str,
    timestamp_ms: i64,
    value: f64,
    expected_primary: u64,
    rejected_ids: &mut BTreeSet<String>,
    stage: &str,
) {
    let (status, body) = push(ingress, QUOTA_ROUTE, &[(METRIC, id, timestamp_ms, value)])
        .unwrap_or_else(|err| {
            panic!(
                "{stage} probe {id} via node {}: transport error: {err}",
                ingress.id
            )
        });
    let msg = String::from_utf8_lossy(&body);
    assert_eq!(
        status, 429,
        "{stage} probe {id} via node {} expected HTTP 429 (must not treat 204/503 as quota cap), got {status}: {msg}",
        ingress.id
    );
    let expected_reason = format!(
        "quota exceeded for active_series (max_active_series={MAX_ACTIVE_SERIES}) on product \"{QUOTA_ROUTE_KEY}\": observed {} > shard_limit {SHARD_LIMIT} (cluster_limit={MAX_ACTIVE_SERIES})",
        SHARD_LIMIT + 1
    );
    assert!(
        msg.starts_with(&expected_reason),
        "{stage} probe {id} via node {} missing exact active_series quota reason {expected_reason:?}: {msg}",
        ingress.id
    );
    let expected_scope = format!(
        "attribution_scope=local_node(node-{expected_primary}, primary_tablets, window=15m,"
    );
    assert!(
        msg.contains(&expected_scope),
        "{stage} probe {id} via node {} missing rejecting storage primary scope {expected_scope:?}: {msg}",
        ingress.id
    );
    for forbidden in [
        "new_series_rate",
        "new_series_burst",
        "max_new_series_per_hour",
        "identity paging",
        "paused on a replica",
        "temporarily unavailable",
    ] {
        assert!(
            !msg.contains(forbidden),
            "{stage} probe {id} via node {} must not confuse active_series cap with {forbidden:?}: {msg}",
            ingress.id
        );
    }
    assert!(
        rejected_ids.insert(id.to_owned()),
        "duplicate probe id {id}"
    );
}

fn assert_export_exact(
    ingress: &Node,
    ledger: &ConfirmedLedger,
    rejected_ids: &BTreeSet<String>,
    stage: &str,
) {
    let query_str = form_urlencoded::Serializer::new(String::new())
        .append_pair("match[]", METRIC)
        .finish();
    let path = format!("{QUOTA_ROUTE}/api/v1/export?{query_str}");
    let (status, body) = ingress
        .http("GET", &path, &[])
        .unwrap_or_else(|err| panic!("{stage} export via node {}: {err}", ingress.id));
    assert_eq!(
        status,
        200,
        "{stage} export via node {}: {}",
        ingress.id,
        String::from_utf8_lossy(&body)
    );
    let text = String::from_utf8(body).unwrap();
    let mut seen: BTreeSet<String> = BTreeSet::new();
    for line in text.lines() {
        let row: Value = serde_json::from_str(line)
            .unwrap_or_else(|err| panic!("{stage} export bad JSON {line}: {err}"));
        let metric = row["metric"].as_object().unwrap();
        assert_eq!(metric.len(), 2, "{stage}: unexpected labels {row}");
        assert_eq!(metric["__name__"], METRIC, "{stage}: {row}");
        let id = metric["id"].as_str().unwrap().to_owned();
        assert!(
            !rejected_ids.contains(&id),
            "{stage} via node {}: rejected over-limit series {id:?} leaked into export: {row}",
            ingress.id
        );
        assert!(
            seen.insert(id.clone()),
            "{stage} via node {}: duplicate series {id:?} in export",
            ingress.id
        );
        let expected = ledger.points.get(&id).unwrap_or_else(|| {
            panic!(
                "{stage} via node {}: unexpected series {id:?} in export",
                ingress.id
            )
        });
        let timestamps: Vec<i64> = row["timestamps"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t.as_i64().unwrap())
            .collect();
        let values: Vec<u64> = row["values"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| {
                let n = v.as_f64().unwrap();
                assert!(n.is_finite(), "{stage}: non-finite value {v}");
                n.to_bits()
            })
            .collect();
        assert_eq!(timestamps.len(), values.len(), "{stage} series {id}");
        let actual: Vec<(i64, u64)> = timestamps.into_iter().zip(values).collect();
        assert_eq!(
            actual, *expected,
            "{stage} via node {}: point mismatch for series {id:?}",
            ingress.id
        );
    }
    assert_eq!(
        seen.len(),
        ledger.len(),
        "{stage} via node {}: export returned {} series, expected {}",
        ingress.id,
        seen.len(),
        ledger.len()
    );
}

fn assert_raw_promql_exact(
    ingress: &Node,
    ledger: &ConfirmedLedger,
    rejected_ids: &BTreeSet<String>,
    query_secs_list: &[i64],
    stage: &str,
) {
    for &query_secs in query_secs_list {
        let query_ms = query_secs * 1000;
        let (status, body) =
            query(ingress, QUOTA_ROUTE, METRIC, query_secs).unwrap_or_else(|err| {
                panic!(
                    "{stage} query at {query_secs} via node {}: {err}",
                    ingress.id
                )
            });
        assert_eq!(
            status,
            200,
            "{stage} query at {query_secs} via node {}: {}",
            ingress.id,
            String::from_utf8_lossy(&body)
        );
        let payload: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(payload["status"], "success", "{stage}: {payload}");
        assert_eq!(
            payload["data"]["resultType"], "vector",
            "{stage}: {payload}"
        );
        let mut actual: BTreeMap<String, u64> = BTreeMap::new();
        for item in payload["data"]["result"].as_array().unwrap() {
            let metric = item["metric"].as_object().unwrap();
            assert_eq!(metric.len(), 2, "{stage}: unexpected metric labels {item}");
            assert_eq!(metric["__name__"], METRIC, "{stage}: {item}");
            let id = metric["id"].as_str().unwrap().to_owned();
            assert!(
                !rejected_ids.contains(&id),
                "{stage} via node {} at {query_secs}: rejected series {id:?} appeared in query",
                ingress.id
            );
            let value_str = item["value"][1].as_str().unwrap();
            let parsed: f64 = value_str.parse().unwrap();
            assert!(
                parsed.is_finite(),
                "{stage}: non-finite query value {value_str:?}"
            );
            assert!(
                actual.insert(id.clone(), parsed.to_bits()).is_none(),
                "{stage} via node {} at {query_secs}: duplicate series {id:?} in query",
                ingress.id
            );
        }
        let expected: BTreeMap<String, u64> = ledger
            .points
            .keys()
            .filter_map(|id| {
                ledger
                    .latest_at_or_before(id, query_ms)
                    .map(|(_, bits)| (id.clone(), bits))
            })
            .collect();
        assert_eq!(
            actual, expected,
            "{stage} via node {} at {query_secs}: PromQL vector mismatch",
            ingress.id
        );
    }

    let final_secs = *query_secs_list.last().unwrap();
    for rejected_id in rejected_ids {
        let expr = format!(r#"{METRIC}{{id="{rejected_id}"}}"#);
        let (status, body) = query(ingress, QUOTA_ROUTE, &expr, final_secs).unwrap_or_else(|err| {
            panic!(
                "{stage} rejected query {expr} via node {}: {err}",
                ingress.id
            )
        });
        assert_eq!(
            status,
            200,
            "{stage} rejected query {expr} via node {}: {}",
            ingress.id,
            String::from_utf8_lossy(&body)
        );
        let payload: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(payload["status"], "success", "{stage}: {payload}");
        assert_eq!(
            payload["data"]["result"],
            json!([]),
            "{stage} via node {}: rejected series {rejected_id:?} must not exist",
            ingress.id
        );
    }
}

#[test]
fn online_expansion_3_to_4_preserves_active_series_quota_across_handoff_and_ingresses() {
    let root = tempfile::tempdir().unwrap();
    let (mut nodes, tls, config) = start_storage_cluster(
        root.path(),
        json!({
            "cluster": "online-quota-handoff",
            "route_key_shared_k": { QUOTA_ROUTE_KEY: DEFAULT_MACRO_SEGMENTS },
            "cardinality_quotas": {
                "scopes": {
                    QUOTA_ROUTE_KEY: { "max_active_series": MAX_ACTIVE_SERIES }
                }
            }
        }),
        3,
        TABLETS,
    );
    wait_for_ready_ingresses(&nodes);

    let (reg_status, reg_body) = after_takeover("register restricted quota route", || {
        push(&nodes[0], QUOTA_ROUTE, &[])
    });
    assert_eq!(
        reg_status,
        204,
        "register {QUOTA_ROUTE}: {}",
        String::from_utf8_lossy(&reg_body)
    );
    let (scope, initial_raft) = eventually("scope allocation for quota:handoff", || {
        let state = raft_disk_state(&nodes[0]);
        let sid = state["catalog"]["route_key_to_scope"][QUOTA_ROUTE_KEY].as_u64()?;
        let version = state["catalog"]["catalog_version"].as_u64()?;
        let synced = nodes.iter().all(|node| {
            node.status()
                .ok()
                .and_then(|status| status["raft"]["catalog_version"].as_u64())
                .is_some_and(|v| v >= version)
        });
        synced.then_some((ScopeId(u32::try_from(sid).unwrap()), state))
    });
    wait_for_query_readiness(&nodes[0], QUOTA_ROUTE, METRIC, &[]);

    let tablet_series = select_tablet_series(scope, &initial_raft);
    let all_tablets: BTreeSet<u64> = (1..=u64::from(TABLETS)).collect();
    let pre_placements = catalog_placements(&initial_raft);
    assert!(
        pre_placements
            .values()
            .all(|p| (1..=3).contains(&p.primary) && (1..=3).contains(&p.secondary)),
        "expected initial 3-node placements: {pre_placements:?}"
    );

    let base_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
        - 300;
    let t1_secs = base_secs;
    let t2_secs = base_secs + 10;
    let t3_secs = base_secs + 20;
    let t4_secs = base_secs + 30;
    let t1_ms = t1_secs * 1000;
    let t2_ms = t2_secs * 1000;
    let t3_ms = t3_secs * 1000;
    let t4_ms = t4_secs * 1000;

    let mut ledger = ConfirmedLedger::default();
    let mut rejected_ids = BTreeSet::new();

    // Phase 1 (pre-expansion): seed 2 confirmed active series per tablet across all 16 real target
    // shards (32/48 active series), leaving exactly 1 measurable slot per tablet (16 total).
    for (&tid, set) in &tablet_series {
        write_single_ok(
            &nodes[0],
            &set.orig_a,
            t1_ms,
            100.0 + tid as f64 + 0.25,
            &mut ledger,
            "pre-join orig_a",
        );
        write_single_ok(
            &nodes[1],
            &set.orig_b,
            t1_ms,
            100.0 + tid as f64 + 0.5,
            &mut ledger,
            "pre-join orig_b",
        );
    }
    let pre_raft = raft_disk_state(&nodes[0]);
    assert_eq!(
        catalog_placements(&pre_raft),
        pre_placements,
        "pre-join writes unexpectedly changed tablet placements"
    );
    let pre_pairs = verify_dual_replica_watermarks(&nodes, &pre_raft, &all_tablets);
    for &tid in &all_tablets {
        assert!(
            pre_pairs[&tid].1 >= PRE_SERIES_PER_TABLET,
            "tablet {tid} committed watermark did not advance on pre-join writes: {:?}",
            pre_pairs[&tid]
        );
    }
    assert_active_counts(
        &nodes,
        scope,
        &pre_placements,
        PRE_SERIES_PER_TABLET,
        "pre-join",
    );
    assert_cardinality_status(
        &nodes[0],
        u64::from(TABLETS) * PRE_SERIES_PER_TABLET,
        "pre-join",
    );
    assert_export_exact(&nodes[0], &ledger, &rejected_ids, "pre-join");

    // Phase 2: real 3 -> 4 online expansion without restarting founding nodes 1..=3.
    let original_pids: Vec<u32> = nodes
        .iter()
        .map(|node| node.child.as_ref().unwrap().id())
        .collect();
    nodes.push(join(root.path(), &tls, &config, 4));
    let dir = root.path().file_name().unwrap_or_default();
    let mut last = None;
    eventually("3->4 expansion completed with node 4 primaries", || {
        // A failed read must not report an earlier poll as the timeout observation.
        drop(last.take());
        let state = raft_disk_state(&nodes[0]);
        let catalog = &state["catalog"];
        let poll = QuotaJoinPoll {
            dir,
            version: catalog["catalog_version"].as_u64(),
            applied: state["last_applied_log"]["index"].as_u64(),
            storage_count: catalog["storage_nodes"]
                .as_object()
                .map(|nodes| nodes.len()),
            expansion_active: !catalog["expansion"].is_null(),
            target: catalog["expansion"]["node"].as_u64(),
            node4_primary: catalog["tablets"]
                .as_array()
                .map(|tablets| tablets.iter().any(|tablet| tablet["primary"] == 4)),
        };
        if poll.unmet().next().is_none() {
            return Some(());
        }
        last = Some(poll);
        None
    });
    wait_for_ready_ingresses(&nodes);
    let settled = wait_for_dual_coverage(&nodes[0], "both copies verified after 3->4 expansion");
    let settled_version = settled["catalog"]["catalog_version"].as_u64().unwrap();
    wait_for_catalog_synced(&nodes, settled_version, 4);
    assert_eq!(
        original_pids,
        nodes[..3]
            .iter()
            .map(|node| node.child.as_ref().unwrap().id())
            .collect::<Vec<_>>(),
        "founding storage nodes must not restart during 3->4 expansion"
    );
    for node in &nodes {
        let status = node.status().unwrap();
        assert_eq!(
            status["raft"]["members"],
            json!([1, 2, 3]),
            "node {}",
            node.id
        );
        assert_eq!(status["raft"]["learners"], json!([4]), "node {}", node.id);
    }

    let post_placements = catalog_placements(&settled);
    let handed_off_tablets: BTreeSet<u64> = all_tablets
        .iter()
        .copied()
        .filter(|&tid| pre_placements[&tid].primary != 4 && post_placements[&tid].primary == 4)
        .collect();
    let retained_tablets: BTreeSet<u64> = all_tablets
        .iter()
        .copied()
        .filter(|&tid| post_placements[&tid].primary != 4)
        .collect();
    assert!(
        !handed_off_tablets.is_empty() && !retained_tablets.is_empty(),
        "expected both handed-off and retained tablets after 3->4 expansion: {post_placements:?}"
    );
    for &tid in &handed_off_tablets {
        assert_ne!(
            pre_placements[&tid].primary, 4,
            "tablet {tid} must have started on a founding voter"
        );
        assert_eq!(post_placements[&tid].primary, 4);
        assert_ne!(post_placements[&tid].secondary, 4);
        assert!(
            post_placements[&tid].epoch > pre_placements[&tid].epoch,
            "handed-off tablet {tid} epoch did not advance: before={:?}, after={:?}",
            pre_placements[&tid],
            post_placements[&tid]
        );
    }

    // Wait via state observation (never fixed sleep) for promoted recovery on node 4 and demoted
    // cleanup on former primaries to settle before issuing post-handoff writes.
    eventually(
        "post-handoff active series accounting converged on all 4 nodes",
        || {
            let scope_key = scope.0.to_string();
            let converged = nodes.iter().all(|node| {
                let Ok(status) = node.status() else {
                    return false;
                };
                let storage = &status["storage"];
                let expected_primaries = post_placements
                    .values()
                    .filter(|p| p.primary == node.id)
                    .count() as u64;
                let expected_active = expected_primaries * PRE_SERIES_PER_TABLET;
                storage["active_series"].as_u64() == Some(expected_active)
                    && storage["active_series_by_scope"][&scope_key].as_u64()
                        == Some(expected_active)
            });
            converged.then_some(())
        },
    );

    let post_handoff_pairs = verify_dual_replica_watermarks(&nodes, &settled, &all_tablets);
    for &tid in &handed_off_tablets {
        assert!(
            post_handoff_pairs[&tid].0 > pre_pairs[&tid].0
                && post_handoff_pairs[&tid].1 >= pre_pairs[&tid].1,
            "handed-off tablet {tid} watermark regressed: before={:?}, after={:?}",
            pre_pairs[&tid],
            post_handoff_pairs[&tid]
        );
    }
    assert_active_counts(
        &nodes,
        scope,
        &post_placements,
        PRE_SERIES_PER_TABLET,
        "post-handoff pre-write",
    );
    assert_cardinality_status(
        &nodes[0],
        u64::from(TABLETS) * PRE_SERIES_PER_TABLET,
        "post-handoff pre-write (old)",
    );
    assert_cardinality_status(
        &nodes[3],
        u64::from(TABLETS) * PRE_SERIES_PER_TABLET,
        "post-handoff pre-write (node 4)",
    );
    for node in &nodes {
        wait_for_query_readiness(node, QUOTA_ROUTE, METRIC, &[]);
    }
    assert_export_exact(
        &nodes[0],
        &ledger,
        &rejected_ids,
        "post-handoff pre-write (old)",
    );
    assert_export_exact(
        &nodes[3],
        &ledger,
        &rejected_ids,
        "post-handoff pre-write (node 4)",
    );

    // Phase 3: append a new timestamp to pre-existing `orig_a` on every tablet (leaving `orig_b`
    // untouched until cap is reached). Must succeed without double-counting active quota.
    for (ord, (&tid, set)) in tablet_series.iter().enumerate() {
        let ingress = if handed_off_tablets.contains(&tid) {
            if ord % 2 == 0 {
                &nodes[3]
            } else {
                &nodes[(pre_placements[&tid].primary - 1) as usize]
            }
        } else {
            &nodes[3]
        };
        write_single_ok(
            ingress,
            &set.orig_a,
            t2_ms,
            200.0 + tid as f64 + 0.25,
            &mut ledger,
            "post-handoff orig_a continuation",
        );
    }
    let post_continue_raft = raft_disk_state(&nodes[0]);
    let post_continue_pairs =
        verify_dual_replica_watermarks(&nodes, &post_continue_raft, &all_tablets);
    for &tid in &all_tablets {
        assert!(
            post_continue_pairs[&tid].1 > post_handoff_pairs[&tid].1,
            "tablet {tid} watermark did not advance on orig_a continuation: before={:?}, after={:?}",
            post_handoff_pairs[&tid],
            post_continue_pairs[&tid]
        );
    }
    assert_active_counts(
        &nodes,
        scope,
        &post_placements,
        PRE_SERIES_PER_TABLET,
        "post-handoff after orig_a continuation",
    );
    assert_cardinality_status(
        &nodes[3],
        u64::from(TABLETS) * PRE_SERIES_PER_TABLET,
        "post-handoff after orig_a continuation",
    );

    // Phase 4: fill the exact remaining 1 slot per tablet with fresh `fill_c` across all 16 real
    // target shards, bringing every shard to `3/3` and the cluster to `48/48`.
    for (ord, (&tid, set)) in tablet_series.iter().enumerate() {
        let ingress = if handed_off_tablets.contains(&tid) {
            if ord % 2 == 0 {
                &nodes[(pre_placements[&tid].primary - 1) as usize]
            } else {
                &nodes[3]
            }
        } else if ord % 2 == 0 {
            &nodes[0]
        } else {
            &nodes[3]
        };
        write_single_ok(
            ingress,
            &set.fill_c,
            t2_ms,
            200.0 + tid as f64 + 0.75,
            &mut ledger,
            "post-handoff fill_c remaining headroom",
        );
    }
    let at_cap_raft = raft_disk_state(&nodes[0]);
    let at_cap_pairs = verify_dual_replica_watermarks(&nodes, &at_cap_raft, &all_tablets);
    for &tid in &all_tablets {
        assert!(
            at_cap_pairs[&tid].1 > post_continue_pairs[&tid].1,
            "tablet {tid} watermark did not advance on fill_c write: before={:?}, after={:?}",
            post_continue_pairs[&tid],
            at_cap_pairs[&tid]
        );
    }
    assert_active_counts(&nodes, scope, &post_placements, SHARD_LIMIT, "at full cap");
    assert_cardinality_status(&nodes[0], MAX_ACTIVE_SERIES, "at full cap (old)");
    assert_cardinality_status(&nodes[3], MAX_ACTIVE_SERIES, "at full cap (node 4)");

    // Phase 5: over-limit new series probes from BOTH old ingress (former primary for handed-off
    // tablets) and new ingress (node 4) MUST fail with HTTP 429 from the original `active_series`
    // policy, without advancing watermarks or leaking into storage.
    let retained_sample_tid = *retained_tablets.iter().next().unwrap();
    let mut probed_tablets = handed_off_tablets.clone();
    probed_tablets.insert(retained_sample_tid);

    for &tid in &probed_tablets {
        let set = &tablet_series[&tid];
        let current_primary = post_placements[&tid].primary;
        let old_ingress = if handed_off_tablets.contains(&tid) {
            &nodes[(pre_placements[&tid].primary - 1) as usize]
        } else {
            &nodes[(current_primary - 1) as usize]
        };
        write_single_expect_active_429(
            old_ingress,
            &set.over_old,
            t3_ms,
            900.0 + tid as f64 + 0.25,
            current_primary,
            &mut rejected_ids,
            &format!("over-limit via old ingress tablet {tid}"),
        );
        write_single_expect_active_429(
            &nodes[3],
            &set.over_new,
            t3_ms,
            900.0 + tid as f64 + 0.5,
            current_primary,
            &mut rejected_ids,
            &format!("over-limit via node 4 ingress tablet {tid}"),
        );
    }
    assert_eq!(
        acknowledged_pairs(&nodes),
        at_cap_pairs,
        "over-limit 429 rejections must not advance any tablet replica watermark"
    );
    assert_active_counts(
        &nodes,
        scope,
        &post_placements,
        SHARD_LIMIT,
        "after over-limit 429 probes",
    );

    // Phase 6: even at full `48/48` active cap, existing active series (including pre-handoff
    // `orig_b` that was never touched after expansion, pre-handoff `orig_a`, and post-handoff
    // `fill_c`) must still accept new timestamps via both old and new ingresses.
    for &tid in &probed_tablets {
        let set = &tablet_series[&tid];
        let old_ingress = if handed_off_tablets.contains(&tid) {
            &nodes[(pre_placements[&tid].primary - 1) as usize]
        } else {
            &nodes[0]
        };
        write_single_ok(
            &nodes[3],
            &set.orig_b,
            t3_ms,
            300.0 + tid as f64 + 0.5,
            &mut ledger,
            &format!("at-cap orig_b continuation via node 4 tablet {tid}"),
        );
        write_single_ok(
            old_ingress,
            &set.orig_a,
            t3_ms,
            300.0 + tid as f64 + 0.25,
            &mut ledger,
            &format!("at-cap orig_a continuation via old ingress tablet {tid}"),
        );
        write_single_ok(
            &nodes[3],
            &set.fill_c,
            t4_ms,
            400.0 + tid as f64 + 0.75,
            &mut ledger,
            &format!("at-cap fill_c continuation via node 4 tablet {tid}"),
        );
    }
    let final_raft = raft_disk_state(&nodes[0]);
    let final_pairs = verify_dual_replica_watermarks(&nodes, &final_raft, &all_tablets);
    for &tid in &probed_tablets {
        assert!(
            final_pairs[&tid].1 >= at_cap_pairs[&tid].1 + 3,
            "probed tablet {tid} watermark did not advance by >= 3 on at-cap continuations: before={:?}, after={:?}",
            at_cap_pairs[&tid],
            final_pairs[&tid]
        );
    }
    assert_active_counts(&nodes, scope, &post_placements, SHARD_LIMIT, "final");
    assert_cardinality_status(&nodes[0], MAX_ACTIVE_SERIES, "final (old)");
    assert_cardinality_status(&nodes[3], MAX_ACTIVE_SERIES, "final (node 4)");

    // Phase 7: independent raw read-back verification (export + raw instant PromQL at every wave)
    // from both old ingress and new ingress (node 4).
    let query_secs = [t1_secs, t2_secs, t3_secs, t4_secs];
    for (tag, ingress) in [("final (old)", &nodes[0]), ("final (node 4)", &nodes[3])] {
        assert_export_exact(ingress, &ledger, &rejected_ids, tag);
        assert_raw_promql_exact(ingress, &ledger, &rejected_ids, &query_secs, tag);
    }

    // Phase 8: recover the same full shards and continue the confirmed history.
    restart::AtCap {
        scope,
        tablet_series,
        pre_placements,
        post_placements,
        expected_pairs: final_pairs,
        ledger,
        rejected_ids,
        query_secs: query_secs.to_vec(),
    }
    .verify(&mut nodes, &config);
}
