// SPDX-License-Identifier: Apache-2.0
//! W8(b) static burst continuity on the first promotion of a live RF=2 secondary.

use super::*;
use hourwing_cluster::version::supports_a1_quota_ledger;
use hourwing_tablet_contract::{
    ScopeGroupId, DEFAULT_MACRO_SEGMENTS, SLOTS_PER_GROUP, SLOTS_PER_MACRO_SEGMENT,
};

const KEY: &str = "quota:promotion";
const ROUTE: &str = "/r/quota:promotion";
const METRIC: &str = "burst_promotion_probe";
const TARGET: u64 = 2;
type Confirmed = BTreeMap<String, Vec<(i64, f64)>>;

// Full shared width makes every slot reachable. Check the actual catalog ranges
// before relying on an equal split of 8 active slots and 2 non-refilling tokens.
fn check_layout(state: &Value, scope: ScopeId) {
    let catalog = &state["catalog"];
    assert_eq!(catalog["route_key_to_scope"][KEY], scope.0);
    assert_eq!(
        catalog["scope_placements"][scope.0.to_string()]["Shared"]["k"],
        DEFAULT_MACRO_SEGMENTS
    );
    assert_eq!(catalog["tablets"].as_array().unwrap().len(), 2);
    let half = SLOTS_PER_GROUP / 2;
    for (tid, start) in [(1, 0), (TARGET, half)] {
        let t = placement(state, tid);
        assert_eq!(t["scope_group"], ScopeGroupId::SHARED.0);
        assert_eq!(t["slot_start"], start);
        assert_eq!(t["slot_end_inclusive"], start + half - 1);
    }
    let version = u16::try_from(catalog["cluster_version"].as_u64().unwrap()).unwrap();
    assert_eq!(version, 1);
    assert!(!supports_a1_quota_ledger(version));
    assert!(catalog["quota_ledger"].is_null());
}

fn check_limits(node: &Node) {
    let path = format!("{ROUTE}/api/v1/status/cardinality?window=15m");
    let (status, body) = node.http("GET", &path, &[]).unwrap();
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    let response: Value = serde_json::from_slice(&body).unwrap();
    let data = &response["data"];
    assert_eq!(data["partial"], false, "{data}");
    let product = data["top_products"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["product"] == KEY)
        .unwrap();
    assert_eq!(product["active_series"], 2, "{product}");
    assert_eq!(product["quota"]["max_active_series"], 8, "{product}");
    assert_eq!(product["quota"]["new_series_burst"], 2, "{product}");
    assert_eq!(product["quota"]["max_new_series_per_hour"], 0, "{product}");
}

fn ids_for(scope: ScopeId, tablet: &Value) -> impl Iterator<Item = String> {
    let subset =
        select_shared_macro_subset(scope, DEFAULT_MACRO_SEGMENTS, DEFAULT_MACRO_SEGMENTS).unwrap();
    let slots =
        tablet["slot_start"].as_u64().unwrap()..=tablet["slot_end_inclusive"].as_u64().unwrap();
    (0..1024).map(|i| i.to_string()).filter(move |id| {
        let labels = [
            CanonicalLabel::new("__name__", METRIC).unwrap(),
            CanonicalLabel::new("id", id).unwrap(),
        ];
        let slot = route_shared_slot(
            scope,
            &encode_canonical_label_bytes(&labels),
            &subset,
            SLOTS_PER_MACRO_SEGMENT,
        )
        .unwrap();
        slots.contains(&u64::from(slot.0))
    })
}

// One sample and one attempt per POST. Only a confirmed write or the exact
// product-level static shard rejection is an admissible observation.
fn write_once(
    node: &Node,
    primary: u64,
    id: &str,
    time: i64,
    value: f64,
    confirmed: &mut Confirmed,
) -> bool {
    let (status, body) = push(node, ROUTE, &[(METRIC, id, time, value)]).unwrap();
    let msg = String::from_utf8_lossy(&body);
    eprintln!(
        "ingress={} primary={primary} id={id} time={time} value={value} HTTP {status} {msg}",
        node.id
    );
    if status == 204 {
        confirmed
            .entry(id.to_owned())
            .or_default()
            .push((time, value));
        return true;
    }
    assert_eq!(status, 429, "id={id} {msg}");
    // A smaller local burst reports waiting_for_cluster_budget even in v1,
    // where no dynamic quota transfer can occur.
    let expected = format!(
        "new_series_rate (new_series_burst=2, max_new_series_per_hour=0) on product \"{KEY}\": \
         requested=1 available=0 burst=1 refill_per_hour=0 retry_after_ms=null \
         (waiting_for_cluster_budget) [shard_budget; cluster_burst=2, cluster_refill_per_hour=0]; \
         attribution_scope=local_node(node-{primary},"
    );
    assert!(
        msg.contains(&expected),
        "id={id} expected {expected}, got {msg}"
    );
    false
}

fn check_export(node: &Node, confirmed: &Confirmed) {
    let path = format!("{ROUTE}/api/v1/export?match%5B%5D={METRIC}");
    let (status, body) = after_takeover("burst history", || node.http("GET", &path, &[]));
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
    let mut seen = BTreeSet::new();
    for line in std::str::from_utf8(&body).unwrap().lines() {
        let row: Value = serde_json::from_str(line).unwrap();
        let id = row["metric"]["id"].as_str().unwrap();
        assert!(seen.insert(id.to_owned()), "duplicate series {row}");
        assert_eq!(row["metric"], json!({"__name__": METRIC, "id": id}));
        let points = confirmed
            .get(id)
            .unwrap_or_else(|| panic!("unconfirmed series {row}"));
        for field in ["timestamps", "values"] {
            assert_eq!(row[field].as_array().unwrap().len(), points.len(), "{row}");
        }
        for (i, &(time, value)) in points.iter().enumerate() {
            assert_eq!(row["timestamps"][i], time, "{row}");
            assert_eq!(row["values"][i].as_f64(), Some(value), "{row}");
        }
    }
    assert_eq!(
        seen.len(),
        confirmed.len(),
        "node {} exported {seen:?}",
        node.id
    );
    eprintln!("node {} verified export {confirmed:?}", node.id);
}

fn check_phase(
    nodes: &[Node],
    scope: ScopeId,
    candidate_pid: u32,
    (primary, secondary, epoch): (u64, u64, u64),
    confirmed: &Confirmed,
) {
    for node in nodes.iter().filter(|n| n.child.is_some()) {
        let state = raft_disk_state(node);
        check_layout(&state, scope);
        assert_eq!(placement(&state, 1)["primary"], 1);
        let t = placement(&state, TARGET);
        assert_eq!(t["primary"], primary, "{t}");
        assert_eq!(t["secondary"], secondary, "{t}");
        assert_eq!(t["epoch"], epoch, "{t}");
        assert_eq!(t["allocated_epoch"], epoch, "{t}");
        let status = node.status().unwrap();
        let storage = &status["storage"];
        assert_eq!(storage["node"], node.id);
        assert_eq!(storage["poisoned"], false);
        assert_eq!(storage["identity_paused"], false);
        if node.id == 3 {
            assert_eq!(storage["pid"], candidate_pid, "secondary restarted");
        }
        let active = storage["active_series_by_scope"][scope.0.to_string()]
            .as_u64()
            .unwrap_or(0);
        let expected = if node.id == primary {
            confirmed.len() - 1
        } else {
            usize::from(node.id == 1)
        };
        assert_eq!(active, expected as u64, "node {}", node.id);
    }
    // The other tablet has exactly one point. Every successful single-point
    // write, including renewal, advances just its own pair's committed prefix.
    let points = confirmed.values().map(Vec::len).sum::<usize>() as u64;
    let receipts = check_live_receipts(nodes, [1, TARGET], [0, 0]);
    assert_eq!(receipts, [1, points - 1]);
    eprintln!(
        "static v1 tablet={TARGET} primary={primary} secondary={secondary} epoch={epoch} \
         node-3 pid={candidate_pid} confirmed IDs={} points={points}",
        confirmed.len()
    );
}

#[test]
fn w8_static_burst_stays_spent_on_first_secondary_promotion() {
    let root = tempfile::tempdir().unwrap();
    let (mut nodes, _, _) = start_storage_cluster(
        root.path(),
        json!({
            "cluster": "burst-promotion",
            "dead_node_delay": "2s",
            "self_monitoring": false,
            "route_key_shared_k": {(KEY): DEFAULT_MACRO_SEGMENTS},
            "cardinality_quotas": {"scopes": {(KEY): {
                "max_active_series": 8, "new_series_burst": 2, "max_new_series_per_hour": 0
            }}}
        }),
        3,
        2,
    );
    let candidate_pid = nodes[2].child.as_ref().unwrap().id();
    wait_for_ready_ingresses(&nodes);
    let (status, body) = after_takeover("register product", || push(&nodes[0], ROUTE, &[]));
    assert_eq!(status, 204, "{}", String::from_utf8_lossy(&body));
    let (scope, state) = eventually("product route on all voters", || {
        let state = raft_disk_state(&nodes[0]);
        let sid = state["catalog"]["route_key_to_scope"][KEY].as_u64()?;
        for node in &nodes {
            if node.status().ok()?["raft"]["routes"][KEY] != sid {
                return None;
            }
        }
        Some((ScopeId(sid.try_into().unwrap()), state))
    });
    check_layout(&state, scope);
    wait_for_query_readiness(&nodes[1], ROUTE, METRIC, &[]);
    let control = ids_for(scope, placement(&state, 1)).next().unwrap();
    let mut ids = ids_for(scope, placement(&state, TARGET));
    let [seed, denied, direct, forwarded]: [String; 4] =
        std::array::from_fn(|_| ids.next().unwrap());
    let started = SystemTime::now();
    let time = i64::try_from(started.duration_since(UNIX_EPOCH).unwrap().as_millis()).unwrap();
    let mut confirmed = Confirmed::new();

    // Exhaust both halves, so even one fresh ACK after promotion exceeds the
    // cluster burst. The target still has three free active slots.
    assert!(write_once(&nodes[0], 1, &control, time, 1., &mut confirmed));
    assert!(write_once(&nodes[1], 2, &seed, time, 2., &mut confirmed));
    assert!(!write_once(&nodes[1], 2, &denied, time, 3., &mut confirmed));
    check_phase(&nodes, scope, candidate_pid, (2, 3, 1), &confirmed);
    check_limits(&nodes[1]);
    check_export(&nodes[1], &confirmed);

    nodes[1].kill();
    for node in [&nodes[0], &nodes[2]] {
        wait_for_placement(node, TARGET, (3, 1));
        wait_for_dual_coverage(node, "promoted pair and backfilled history");
        wait_for_ready_ingresses(std::slice::from_ref(node));
    }
    check_phase(&nodes, scope, candidate_pid, (3, 1, 2), &confirmed);
    check_export(&nodes[2], &confirmed);

    // Preserve evidence of a bad ACK through renewal and export before failing.
    for (node, id, value) in [(&nodes[2], &direct, 4.), (&nodes[0], &forwarded, 5.)] {
        if write_once(node, 3, id, time, value, &mut confirmed) {
            eprintln!(
                "static burst exceeded by id={id} at epoch 2: tablet {TARGET} {}/1, cluster {}/2",
                confirmed.len() - 1,
                confirmed.len()
            );
        }
    }
    assert!(write_once(
        &nodes[2],
        3,
        &seed,
        time + 1,
        6.,
        &mut confirmed
    ));
    check_phase(&nodes, scope, candidate_pid, (3, 1, 2), &confirmed);
    check_export(&nodes[2], &confirmed);
    check_export(&nodes[0], &confirmed);
    assert!(started.elapsed().unwrap() < Duration::from_secs(15 * 60));
    assert_eq!(
        confirmed.len(),
        2,
        "static burst reissued on promotion, confirmed={confirmed:?}"
    );
}
