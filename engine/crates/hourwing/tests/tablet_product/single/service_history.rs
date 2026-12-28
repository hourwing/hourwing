// SPDX-License-Identifier: Apache-2.0
//! M3 service cross-host history attribution regression (item 163; `HOURWING-PLAN.md` §2.1/§6,
//! `ROADMAP.md` Entity acceptance scenarios).
//!
//! Boundary & scope notes:
//! - Exercises both real deployment modes serially on one shared ground-truth dataset:
//!   1. Single-node mode (`hourwing start --single-node`, RF=1) via `super::single_node`/`launch`.
//!   2. Three-process cluster mode (RF=2) via `start_nodes`.
//! - Strictly separates server-side native metric storage/export from client-side historical
//!   entity correlation:
//!   - Server side: real Remote Write acknowledgements (`HTTP 204`), fail-closed/rejected
//!     unacknowledged writes (never `204`), tenant route isolation (`/r/<tenant>`), and exact
//!     raw-millisecond JSONL export (`/api/v1/export`, no PromQL lookback/nearest-value fill).
//!     Hourwing exposes no native server-side entity query HTTP API (default-off; probed as `404`).
//!   - Client side: local, opt-in authorized correlation over the exported raw series using
//!     `hourwing_tablet_contract::{entity_events::PodHistory, series::entity::EntityHistory,
//!     series::prom_entity::PromEntityResolver}` and `ReplicaSeriesDirectory`.
//! - Fallback 1 (explicit workload model): a stable `Deployment` UID (`deploy-checkout-stable`)
//!   represents the observed logical workload across Pod/Node transitions. This intentionally
//!   excludes Kubernetes `Service` traffic attribution and never infers requests from a Service VIP.
//! - Local single-host functional replay of logical Kubernetes Pod/Node transitions only; does not
//!   simulate physical cross-host migration, cross-node transactions, or single-node directory
//!   conversion, and makes no performance claims.

use super::*;
use hourwing_remote::{for_each_series, SeriesBuf};
use hourwing_tablet_contract::entity_events::{
    ChangeKind, PathVersions, PodAttributes, PodHistory, PodQuery, PodVersion,
};
use hourwing_tablet_contract::series::entity::{
    Entity, EntityError, EntityHistory, EntityQuery, EntityScope, PodPlacement,
};
use hourwing_tablet_contract::series::prom_entity::{
    Evidence, PointResolution, PromBinding, PromEntityResolver, Source, Unresolved,
};
use hourwing_tablet_contract::{
    Epoch, OriginSeq, ReadWatermark, ReplicaSeriesDirectory, SeriesDef, SeriesId, SlotId,
    SlotRange, TabletId, TabletSeq, TimeRange,
};

const METRIC: &str = "m3_service_requests_total";
const TENANT_A_KEY: &str = "m3-svc-a:checkout";
const TENANT_A_ROUTE: &str = "/r/m3-svc-a:checkout";
const TENANT_B_KEY: &str = "m3-svc-b:checkout";
const TENANT_B_ROUTE: &str = "/r/m3-svc-b:checkout";

const CLUSTER: &str = "prod-east";
const NAMESPACE: &str = "checkout";

// Fallback 1: stable Deployment UID represents the observed logical workload (excludes Service
// traffic attribution; Service VIPs cannot establish Pod or request provenance).
const WORKLOAD_DEPLOY: &str = "deploy-checkout-stable";
const OTHER_DEPLOY: &str = "deploy-other-workload";
const RS_V1: &str = "rs-checkout-v1";
const RS_V2: &str = "rs-checkout-v2";
const RS_OTHER: &str = "rs-other-v1";

const NODE_A: &str = "node-host-a";
const NODE_B: &str = "node-host-b";
const NODE_C: &str = "node-host-c";

const POD_NAME_REUSED: &str = "checkout-0";
const POD_NAME_HANDOFF: &str = "checkout-1";
const POD_UID_OLD: &str = "pod-uid-old-1";
const POD_UID_NEW: &str = "pod-uid-new-2";
const POD_UID_HANDOFF: &str = "pod-uid-handoff-3";
const POD_UID_OTHER: &str = "pod-uid-other-4";

const IP_OLD: &str = "10.244.1.10:8080";
const IP_NEW: &str = "10.244.2.20:8080";
const IP_HANDOFF: &str = "10.244.3.30:8080";
const SERVICE_VIP: &str = "10.96.0.100:80";

const ENTITY_BUDGET: usize = 1 << 20;
const PINNED_WATERMARK: ReadWatermark = ReadWatermark::new(Epoch(1), TabletSeq(1));

// Raw-millisecond timeline relative to TIME_MS. Non-round-second offsets prove exact millisecond
// export preservation and exclude PromQL lookback / nearest-value interpolation.
const T_OLD_START: i64 = TIME_MS + 10_000;
const T_OLD_BEFORE: i64 = TIME_MS + 12_345;
const T_UNACKED_INVALID: i64 = TIME_MS + 14_000;
const T_OLD_LATE: i64 = TIME_MS + 15_789;
const T_UNACKED_UNAVAILABLE: i64 = TIME_MS + 16_000;
const T_OLD_LAST_MS: i64 = TIME_MS + 19_999;
const T_OLD_END: i64 = TIME_MS + 20_000;

const T_GAP_LATE: i64 = TIME_MS + 24_567;
const T_GAP_MID: i64 = TIME_MS + 25_000;

const T_NEW_START: i64 = TIME_MS + 30_000;
const T_NEW_CONFLICT: i64 = TIME_MS + 35_000;
const T_NEW_MID: i64 = TIME_MS + 35_432;
const T_NEW_LAST_MS: i64 = TIME_MS + 39_999;

// Exact contiguous handoff boundary: NEW_POD owns [T_NEW_START, T_HANDOFF_START),
// HANDOFF_POD owns [T_HANDOFF_START, T_HANDOFF_END). T_HANDOFF_START must never double-count.
const T_HANDOFF_START: i64 = TIME_MS + 40_000;
const T_HANDOFF_MID: i64 = TIME_MS + 45_123;
const T_HANDOFF_END: i64 = TIME_MS + 50_000;

const T_OTHER_START: i64 = TIME_MS + 60_000;
const T_OTHER_MID: i64 = TIME_MS + 65_000;
const T_OTHER_END: i64 = TIME_MS + 70_000;

const VAL_UNACKED_INVALID: f64 = 7_777.0;
const VAL_UNACKED_UNAVAILABLE: f64 = 8_888.0;
const VAL_TENANT_B_BEFORE: f64 = 9_001.0;
const VAL_TENANT_B_AFTER: f64 = 9_002.0;

type LabelMap = BTreeMap<String, String>;
type SeriesLedger = BTreeMap<LabelMap, BTreeMap<i64, f64>>;
type ExpectedPlacement<'a> = Result<(Evidence, PodPlacement<'a>), Unresolved>;
type ExpectedPoint<'a> = (i64, ExpectedPlacement<'a>);

#[derive(Clone, Debug, Eq, PartialEq)]
struct ModeSummary {
    exported_series_count: usize,
    exported_point_count: usize,
    /// Attributed points belonging to `WORKLOAD_DEPLOY`, keyed by `(exact_ms, node_uid, pod_uid)`
    /// with sorted f64 bits to guarantee exact cross-mode agreement without float-equality quirks.
    workload_timeline: BTreeMap<(i64, String, String), Vec<u64>>,
    /// Count of points per `Unresolved` classification across all exported Tenant A series.
    unresolved_counts: BTreeMap<&'static str, usize>,
}

struct SeriesSpec {
    labels: &'static [(&'static str, &'static str)],
    samples: &'static [(i64, f64)],
}

fn canonical_label_map(labels: &[(&str, &str)]) -> LabelMap {
    labels
        .iter()
        .map(|&(k, v)| (k.to_owned(), v.to_owned()))
        .collect()
}

fn old_uid_labels() -> &'static [(&'static str, &'static str)] {
    &[
        ("__name__", METRIC),
        ("cluster", CLUSTER),
        ("instance", IP_OLD),
        ("namespace", NAMESPACE),
        ("pod", POD_NAME_REUSED),
        ("pod_uid", POD_UID_OLD),
    ]
}

fn new_uid_labels() -> &'static [(&'static str, &'static str)] {
    &[
        ("__name__", METRIC),
        ("cluster", CLUSTER),
        ("instance", IP_NEW),
        ("namespace", NAMESPACE),
        ("pod", POD_NAME_REUSED),
        ("pod_uid", POD_UID_NEW),
    ]
}

fn handoff_uid_labels() -> &'static [(&'static str, &'static str)] {
    &[
        ("__name__", METRIC),
        ("cluster", CLUSTER),
        ("instance", IP_HANDOFF),
        ("namespace", NAMESPACE),
        ("pod", POD_NAME_HANDOFF),
        ("pod_uid", POD_UID_HANDOFF),
    ]
}

fn alias_only_labels() -> &'static [(&'static str, &'static str)] {
    &[
        ("__name__", METRIC),
        ("cluster", CLUSTER),
        ("namespace", NAMESPACE),
        ("pod", POD_NAME_REUSED),
        ("stream", "alias_only"),
    ]
}

fn other_workload_labels() -> &'static [(&'static str, &'static str)] {
    &[
        ("__name__", METRIC),
        ("cluster", CLUSTER),
        ("instance", IP_OLD),
        ("namespace", NAMESPACE),
        ("pod", POD_NAME_REUSED),
        ("pod_uid", POD_UID_OTHER),
    ]
}

fn vip_only_labels() -> &'static [(&'static str, &'static str)] {
    &[
        ("__name__", METRIC),
        ("cluster", CLUSTER),
        ("instance", SERVICE_VIP),
        ("namespace", NAMESPACE),
        ("service_vip", SERVICE_VIP),
    ]
}

fn tenant_a_batches() -> [Vec<SeriesSpec>; 3] {
    [
        // Batch 1: initial pre-move observations on NODE_A plus VIP-only baseline.
        vec![
            SeriesSpec {
                labels: old_uid_labels(),
                samples: &[
                    (T_OLD_BEFORE, 10.0),
                    (T_OLD_LAST_MS, 11.0),
                    (T_OLD_END, 12.0),
                ],
            },
            SeriesSpec {
                labels: alias_only_labels(),
                samples: &[(T_OLD_BEFORE, 40.0), (T_OLD_END, 41.0)],
            },
            SeriesSpec {
                labels: vip_only_labels(),
                samples: &[(T_OLD_BEFORE, 60.0)],
            },
        ],
        // Batch 2: post-move observations on NODE_B, contiguous handoff to NODE_C, evidence gap,
        // same-name different-UID conflict counterexamples, and unrelated workload reuse.
        vec![
            SeriesSpec {
                labels: old_uid_labels(),
                samples: &[(T_NEW_CONFLICT, 13.0), (T_OTHER_MID, 14.0)],
            },
            SeriesSpec {
                labels: new_uid_labels(),
                samples: &[
                    (T_NEW_START, 20.0),
                    (T_NEW_MID, 21.0),
                    (T_HANDOFF_START, 22.0),
                ],
            },
            SeriesSpec {
                labels: handoff_uid_labels(),
                samples: &[
                    (T_NEW_LAST_MS, 30.0),
                    (T_HANDOFF_START, 31.0),
                    (T_HANDOFF_MID, 32.0),
                    (T_HANDOFF_END, 33.0),
                ],
            },
            SeriesSpec {
                labels: alias_only_labels(),
                samples: &[
                    (T_GAP_MID, 42.0),
                    (T_NEW_MID, 43.0),
                    (T_HANDOFF_START, 44.0),
                    (T_OTHER_MID, 45.0),
                ],
            },
            SeriesSpec {
                labels: other_workload_labels(),
                samples: &[(T_OTHER_MID, 50.0)],
            },
            SeriesSpec {
                labels: vip_only_labels(),
                samples: &[(T_NEW_MID, 61.0)],
            },
        ],
        // Batch 3: late out-of-order samples arriving after post-move and handoff writes.
        vec![
            SeriesSpec {
                labels: old_uid_labels(),
                samples: &[(T_OLD_LATE, 10.5), (T_GAP_LATE, 12.5)],
            },
            SeriesSpec {
                labels: new_uid_labels(),
                samples: &[(T_NEW_LAST_MS, 21.5)],
            },
            SeriesSpec {
                labels: alias_only_labels(),
                samples: &[(T_OLD_LATE, 40.5)],
            },
        ],
    ]
}

fn tenant_b_batch() -> Vec<SeriesSpec> {
    // Same labels as Tenant A's old Pod, written into Tenant B's isolated route with distinct values.
    vec![SeriesSpec {
        labels: old_uid_labels(),
        samples: &[
            (T_OLD_BEFORE, VAL_TENANT_B_BEFORE),
            (T_NEW_MID, VAL_TENANT_B_AFTER),
        ],
    }]
}

fn encode_batch(specs: &[SeriesSpec]) -> Vec<u8> {
    let mut raw = Vec::new();
    for spec in specs {
        let samples: Vec<Sample> = spec
            .samples
            .iter()
            .map(|&(timestamp, value)| Sample { timestamp, value })
            .collect();
        encode_series(&mut raw, spec.labels, &samples);
    }
    snappy_compress(&raw)
}

fn record_ledger(ledger: &mut SeriesLedger, specs: &[SeriesSpec]) {
    for spec in specs {
        let entry = ledger.entry(canonical_label_map(spec.labels)).or_default();
        for &(ts, val) in spec.samples {
            entry.insert(ts, val);
        }
    }
}

fn register_route_with_retry(node: &Node, route: &str) {
    eventually(
        &format!("register route {route} on node {}", node.id),
        || match push(node, route, &[]) {
            Ok((204, _)) => Some(()),
            Ok((503, _)) | Err(_) => None,
            Ok((status, body)) => panic!(
                "register {route} on node {} failed with HTTP {status}: {}",
                node.id,
                String::from_utf8_lossy(&body)
            ),
        },
    );
}

fn fetch_cluster_status(node: &Node) -> Value {
    let (status, body) = eventually(
        &format!("GET /api/v1/status/cluster on node {}", node.id),
        || match node.http("GET", "/api/v1/status/cluster", &[]) {
            Ok((200, body)) => Some((200, body)),
            Ok((503, _)) | Err(_) => None,
            Ok((status, body)) => panic!(
                "/api/v1/status/cluster on node {} returned HTTP {status}: {}",
                node.id,
                String::from_utf8_lossy(&body)
            ),
        },
    );
    assert_eq!(status, 200);
    serde_json::from_slice::<Value>(&body).expect("cluster status JSON")["data"].clone()
}

fn resolve_scope_id(nodes: &[Node], route_key: &str) -> ScopeId {
    eventually(&format!("scope_id for route {route_key}"), || {
        let mut agreed: Option<u32> = None;
        for node in nodes {
            let (status, body) = node.http("GET", "/api/v1/status/cluster", &[]).ok()?;
            if status != 200 {
                return None;
            }
            let doc: Value = serde_json::from_slice(&body).ok()?;
            let sid = doc["data"]["routes"]
                .as_array()?
                .iter()
                .find(|entry| entry["route_key"].as_str() == Some(route_key))
                .and_then(|entry| entry["scope_id"].as_u64())
                .and_then(|v| u32::try_from(v).ok())?;
            if let Some(prev) = agreed {
                if prev != sid {
                    return None;
                }
            } else {
                agreed = Some(sid);
            }
        }
        agreed.map(ScopeId)
    })
}

fn write_acked_batch(node: &Node, route: &str, specs: &[SeriesSpec], ledger: &mut SeriesLedger) {
    let compressed = encode_batch(specs);
    let path = format!("{route}/api/v1/write");
    eventually(
        &format!("acked write to {path} via node {}", node.id),
        || match node.http("POST", &path, &compressed) {
            Ok((204, _)) => Some(()),
            Ok((503, _)) | Err(_) => None,
            Ok((status, body)) => panic!(
                "write to {path} via node {} failed with HTTP {status}: {}",
                node.id,
                String::from_utf8_lossy(&body)
            ),
        },
    );
    record_ledger(ledger, specs);
}

fn export_raw_series(node: &Node, route: &str) -> SeriesLedger {
    let path = format!("{route}/api/v1/export?match%5B%5D={METRIC}");
    let bytes = eventually(
        &format!("export {path} via node {}", node.id),
        || match node.http("GET", &path, &[]) {
            Ok((200, body)) => Some(body),
            Ok((503, _)) | Err(_) => None,
            Ok((status, body)) => panic!(
                "export {path} via node {} failed with HTTP {status}: {}",
                node.id,
                String::from_utf8_lossy(&body)
            ),
        },
    );
    let text = String::from_utf8(bytes).expect("export UTF-8");
    let mut exported: SeriesLedger = BTreeMap::new();
    for line in text.lines() {
        if line.is_empty() {
            continue;
        }
        let row: Value = serde_json::from_str(line).expect("export JSONL row");
        let metric_obj = row["metric"].as_object().expect("metric object");
        let mut labels = BTreeMap::new();
        for (k, v) in metric_obj {
            labels.insert(
                k.clone(),
                v.as_str().expect("label value string").to_owned(),
            );
        }
        let timestamps = row["timestamps"].as_array().expect("timestamps array");
        let values = row["values"].as_array().expect("values array");
        assert_eq!(
            timestamps.len(),
            values.len(),
            "export timestamps/values length mismatch: {line}"
        );
        let mut points = BTreeMap::new();
        let mut prev_ts: Option<i64> = None;
        for (ts_v, val_v) in timestamps.iter().zip(values.iter()) {
            let ts = ts_v.as_i64().expect("raw millisecond i64 timestamp");
            if let Some(prev) = prev_ts {
                assert!(
                    ts > prev,
                    "export timestamps must be strictly ascending: prev={prev} cur={ts} line={line}"
                );
            }
            prev_ts = Some(ts);
            let val = val_v.as_f64().expect("finite float export value");
            assert!(points.insert(ts, val).is_none(), "duplicate timestamp {ts}");
        }
        assert!(
            exported.insert(labels, points).is_none(),
            "duplicate exported series in {path}: {line}"
        );
    }
    exported
}

fn assert_ledger_matches(mode: &str, route: &str, exported: &SeriesLedger, acked: &SeriesLedger) {
    assert_eq!(
        exported.len(),
        acked.len(),
        "{mode} {route}: exported series count mismatch\nexported={exported:?}\nacked={acked:?}"
    );
    for (labels, expected_points) in acked {
        let actual_points = exported
            .get(labels)
            .unwrap_or_else(|| panic!("{mode} {route}: missing exported series {labels:?}"));
        assert_eq!(
            actual_points.len(),
            expected_points.len(),
            "{mode} {route}: point count mismatch for {labels:?}\nactual={actual_points:?}\nexpected={expected_points:?}"
        );
        for (&ts, &expected_val) in expected_points {
            let actual_val = actual_points.get(&ts).copied().unwrap_or_else(|| {
                panic!("{mode} {route}: missing exact millisecond ts={ts} for {labels:?}")
            });
            assert_eq!(
                actual_val.to_bits(),
                expected_val.to_bits(),
                "{mode} {route}: value mismatch at ts={ts} for {labels:?}"
            );
        }
    }
}

fn assert_unacked_absent(
    mode: &str,
    exported: &SeriesLedger,
    unacked_points: &[(LabelMap, i64, f64)],
) {
    for (labels, ts, val) in unacked_points {
        if let Some(points) = exported.get(labels) {
            assert!(
                !points.contains_key(ts),
                "{mode}: unacknowledged ts={ts} leaked into export for {labels:?}"
            );
        }
        for (exp_labels, points) in exported {
            for (&exp_ts, &exp_val) in points {
                assert_ne!(
                    (exp_ts, exp_val.to_bits()),
                    (*ts, val.to_bits()),
                    "{mode}: unacknowledged sample (ts={ts}, val={val}) leaked under {exp_labels:?}"
                );
            }
        }
    }
}

fn authorized_pod_versions(owner: EntityScope<'static>) -> Vec<PodVersion<'static>> {
    let versions = PathVersions {
        pod: "rv-pod-1",
        node: "rv-node-1",
        replica_set: "rv-rs-1",
        deployment: "rv-deploy-1",
    };
    let old_attrs = PodAttributes {
        pod: POD_NAME_REUSED,
        instance: IP_OLD,
        node_uid: NODE_A,
        replica_set_uid: RS_V1,
        deployment_uid: WORKLOAD_DEPLOY,
        phase: Some("Running"),
    };
    let new_attrs = PodAttributes {
        pod: POD_NAME_REUSED,
        instance: IP_NEW,
        node_uid: NODE_B,
        replica_set_uid: RS_V2,
        deployment_uid: WORKLOAD_DEPLOY,
        phase: Some("Running"),
    };
    let handoff_attrs = PodAttributes {
        pod: POD_NAME_HANDOFF,
        instance: IP_HANDOFF,
        node_uid: NODE_C,
        replica_set_uid: RS_V2,
        deployment_uid: WORKLOAD_DEPLOY,
        phase: Some("Running"),
    };
    let other_attrs = PodAttributes {
        pod: POD_NAME_REUSED,
        instance: IP_OLD,
        node_uid: NODE_A,
        replica_set_uid: RS_OTHER,
        deployment_uid: OTHER_DEPLOY,
        phase: Some("Running"),
    };

    vec![
        // Snapshot 0 -> 1 certifies OLD_POD on [T_OLD_START, T_OLD_END).
        PodVersion {
            owner,
            pod_uid: POD_UID_OLD,
            attributes: old_attrs,
            versions,
            snapshot: 0,
            read: TimeRange::inclusive(T_OLD_START - 50, T_OLD_START).unwrap(),
            valid_until_ms: Some(T_OLD_END),
        },
        PodVersion {
            owner,
            pod_uid: POD_UID_OLD,
            attributes: old_attrs,
            versions,
            snapshot: 1,
            read: TimeRange::inclusive(T_OLD_END, T_OLD_END + 50).unwrap(),
            valid_until_ms: None,
        },
        // Evidence gap: [T_OLD_END, T_NEW_START) has no witnessed observation.
        // Snapshot 2 -> 3 certifies NEW_POD on [T_NEW_START, T_HANDOFF_START).
        PodVersion {
            owner,
            pod_uid: POD_UID_NEW,
            attributes: new_attrs,
            versions,
            snapshot: 2,
            read: TimeRange::inclusive(T_NEW_START - 50, T_NEW_START).unwrap(),
            valid_until_ms: Some(T_HANDOFF_START),
        },
        // Snapshot 3 ends NEW_POD at T_HANDOFF_START and starts HANDOFF_POD at T_HANDOFF_START
        // with distinct pod name and IP, testing zero double-counting at a contiguous boundary.
        PodVersion {
            owner,
            pod_uid: POD_UID_NEW,
            attributes: new_attrs,
            versions,
            snapshot: 3,
            read: TimeRange::inclusive(T_HANDOFF_START, T_HANDOFF_START).unwrap(),
            valid_until_ms: None,
        },
        PodVersion {
            owner,
            pod_uid: POD_UID_HANDOFF,
            attributes: handoff_attrs,
            versions,
            snapshot: 3,
            read: TimeRange::inclusive(T_HANDOFF_START, T_HANDOFF_START).unwrap(),
            valid_until_ms: Some(T_HANDOFF_END),
        },
        // Snapshot 4 certifies HANDOFF_POD on [T_HANDOFF_START, T_HANDOFF_END); after T_HANDOFF_END
        // valid_until_ms is None (never open-ended infinity).
        PodVersion {
            owner,
            pod_uid: POD_UID_HANDOFF,
            attributes: handoff_attrs,
            versions,
            snapshot: 4,
            read: TimeRange::inclusive(T_HANDOFF_END, T_HANDOFF_END + 50).unwrap(),
            valid_until_ms: None,
        },
        // Snapshot 5 -> 6 certifies OTHER_WORKLOAD_POD reusing POD_NAME_REUSED and IP_OLD under a
        // different UID and different Deployment on [T_OTHER_START, T_OTHER_END).
        PodVersion {
            owner,
            pod_uid: POD_UID_OTHER,
            attributes: other_attrs,
            versions,
            snapshot: 5,
            read: TimeRange::inclusive(T_OTHER_START - 50, T_OTHER_START).unwrap(),
            valid_until_ms: Some(T_OTHER_END),
        },
        PodVersion {
            owner,
            pod_uid: POD_UID_OTHER,
            attributes: other_attrs,
            versions,
            snapshot: 6,
            read: TimeRange::inclusive(T_OTHER_END, T_OTHER_END + 50).unwrap(),
            valid_until_ms: None,
        },
    ]
}

fn unresolved_name(reason: Unresolved) -> &'static str {
    match reason {
        Unresolved::MissingMetric => "MissingMetric",
        Unresolved::MetricMismatch => "MetricMismatch",
        Unresolved::MissingIssuer => "MissingIssuer",
        Unresolved::IssuerMismatch => "IssuerMismatch",
        Unresolved::InvalidLabel => "InvalidLabel",
        Unresolved::DuplicateLabel => "DuplicateLabel",
        Unresolved::UnregisteredUid => "UnregisteredUid",
        Unresolved::NoTrustedIdentity => "NoTrustedIdentity",
        Unresolved::PodUidConflict => "PodUidConflict",
        Unresolved::PodNameConflict => "PodNameConflict",
        Unresolved::EndpointConflict => "EndpointConflict",
        Unresolved::HistoryGap => "HistoryGap",
        Unresolved::HistoryConflict => "HistoryConflict",
        Unresolved::StaleMarker => "StaleMarker",
    }
}

fn verify_client_history_correlation(
    mode: &str,
    scope_a: ScopeId,
    scope_b: ScopeId,
    exported_a: &SeriesLedger,
) -> ModeSummary {
    let owner_a = EntityScope {
        scope: scope_a,
        cluster: Some(CLUSTER),
        namespace: NAMESPACE,
    };
    let owner_b = EntityScope {
        scope: scope_b,
        cluster: Some(CLUSTER),
        namespace: NAMESPACE,
    };

    let rows = authorized_pod_versions(owner_a);
    let placements: Vec<PodPlacement<'static>> = rows
        .iter()
        .copied()
        .filter_map(PodVersion::placement)
        .collect();
    assert_eq!(
        placements.len(),
        4,
        "{mode}: expected 4 certified placements"
    );

    let pod_history = PodHistory::build(owner_a, &rows, ENTITY_BUDGET).unwrap();
    let entity_history = EntityHistory::build(owner_a, &placements, ENTITY_BUDGET).unwrap();

    // Populate a pinned ReplicaSeriesDirectory directly from the actual exported Tenant A series.
    let mut directory = ReplicaSeriesDirectory::new(TabletId(1), SlotRange::new(0, 127).unwrap());
    let mut id_by_labels: BTreeMap<LabelMap, SeriesId> = BTreeMap::new();
    for (idx, labels) in exported_a.keys().enumerate() {
        let mut canonical: Vec<CanonicalLabel> = labels
            .iter()
            .map(|(k, v)| CanonicalLabel::new(k.as_str(), v.as_str()).unwrap())
            .collect();
        canonical.sort_unstable();
        let series_id = SeriesId::encode(SlotId(1), (idx + 1) as u64).unwrap();
        let origin = OriginSeq::new(Epoch(1), TabletSeq(1), idx as u32);
        directory
            .apply_series_def(SeriesDef::new(scope_a, series_id, canonical, origin).unwrap())
            .unwrap();
        id_by_labels.insert(labels.clone(), series_id);
    }

    let full_window = TimeRange::inclusive(T_OLD_START - 1_000, T_OTHER_END + 1_000).unwrap();

    // 1. PodHistory exact-millisecond point checks, change detection, and cross-tenant refusal.
    let pod_q = |pod_uid: &'static str| PodQuery {
        owner: owner_a,
        pod_uid,
        max_bytes: ENTITY_BUDGET,
    };
    assert_eq!(
        pod_history
            .at(pod_q(POD_UID_OLD), T_OLD_BEFORE)
            .unwrap()
            .unwrap()
            .attributes
            .node_uid,
        NODE_A
    );
    assert_eq!(
        pod_history
            .at(pod_q(POD_UID_OLD), T_OLD_LATE)
            .unwrap()
            .unwrap()
            .attributes
            .node_uid,
        NODE_A
    );
    assert_eq!(
        pod_history
            .at(pod_q(POD_UID_OLD), T_OLD_LAST_MS)
            .unwrap()
            .unwrap()
            .attributes
            .node_uid,
        NODE_A
    );
    assert!(
        pod_history
            .at(pod_q(POD_UID_OLD), T_OLD_END)
            .unwrap()
            .is_none(),
        "{mode}: OLD_POD exclusive upper boundary must not match"
    );
    assert_eq!(
        pod_history
            .at(pod_q(POD_UID_NEW), T_NEW_LAST_MS)
            .unwrap()
            .unwrap()
            .attributes
            .node_uid,
        NODE_B
    );
    assert!(
        pod_history
            .at(pod_q(POD_UID_NEW), T_HANDOFF_START)
            .unwrap()
            .is_none(),
        "{mode}: NEW_POD exclusive upper boundary must not double-count at handoff"
    );
    assert!(
        pod_history
            .at(pod_q(POD_UID_HANDOFF), T_NEW_LAST_MS)
            .unwrap()
            .is_none(),
        "{mode}: HANDOFF_POD must not match 1ms before handoff"
    );
    assert_eq!(
        pod_history
            .at(pod_q(POD_UID_HANDOFF), T_HANDOFF_START)
            .unwrap()
            .unwrap()
            .attributes
            .node_uid,
        NODE_C
    );
    assert!(
        pod_history
            .at(pod_q(POD_UID_HANDOFF), T_HANDOFF_END)
            .unwrap()
            .is_none(),
        "{mode}: HANDOFF_POD must not extend past last observation"
    );

    let old_changes = pod_history
        .changes(pod_q(POD_UID_OLD), full_window)
        .unwrap();
    assert!(
        old_changes.iter().any(|c| {
            c.kind == ChangeKind::PodNameReused
                && c.before.pod_uid == POD_UID_OLD
                && c.after.pod_uid == POD_UID_NEW
                && !c.skipped_snapshots
        }),
        "{mode}: expected PodNameReused old->new in {old_changes:?}"
    );
    assert!(
        old_changes.iter().any(|c| {
            c.kind == ChangeKind::InstanceReused
                && c.before.pod_uid == POD_UID_OLD
                && c.after.pod_uid == POD_UID_OTHER
                && c.skipped_snapshots
        }),
        "{mode}: expected InstanceReused old->other with skipped snapshots in {old_changes:?}"
    );
    assert_eq!(
        pod_history.at(
            PodQuery {
                owner: owner_b,
                pod_uid: POD_UID_OLD,
                max_bytes: ENTITY_BUDGET,
            },
            T_OLD_BEFORE,
        ),
        Err(EntityError::ScopeMismatch),
        "{mode}: PodHistory must reject other tenant scope"
    );

    // 2. EntityHistory::select verifies stable Deployment workload attribution across hosts,
    //    excludes other workloads & Service VIP, and enforces tenant isolation.
    let workload_sel = entity_history
        .select(
            &directory,
            scope_a,
            PINNED_WATERMARK,
            None,
            full_window,
            EntityQuery {
                entity: Entity::Deployment(WORKLOAD_DEPLOY),
                metric: METRIC,
                labels: &[],
                max_bytes: ENTITY_BUDGET,
            },
        )
        .unwrap();

    let old_sid = id_by_labels[&canonical_label_map(old_uid_labels())];
    let new_sid = id_by_labels[&canonical_label_map(new_uid_labels())];
    let handoff_sid = id_by_labels[&canonical_label_map(handoff_uid_labels())];
    let alias_sid = id_by_labels[&canonical_label_map(alias_only_labels())];
    let other_sid = id_by_labels[&canonical_label_map(other_workload_labels())];
    let vip_sid = id_by_labels[&canonical_label_map(vip_only_labels())];

    let selected_ids: BTreeSet<SeriesId> = workload_sel.ids().iter().copied().collect();
    assert_eq!(
        selected_ids,
        BTreeSet::from([old_sid, new_sid, handoff_sid, alias_sid]),
        "{mode}: Deployment selection must exclude unrelated workload and Service VIP"
    );
    assert!(!selected_ids.contains(&other_sid));
    assert!(!selected_ids.contains(&vip_sid));

    // Verify exact boundary and gap semantics on EntitySelection::placement_at.
    assert_eq!(
        workload_sel
            .placement_at(old_sid, T_OLD_LATE)
            .unwrap()
            .node_uid,
        NODE_A
    );
    assert!(workload_sel.placement_at(old_sid, T_OLD_END).is_none());
    assert!(workload_sel.placement_at(old_sid, T_GAP_LATE).is_none());
    assert!(workload_sel.placement_at(old_sid, T_NEW_CONFLICT).is_none());
    assert_eq!(
        workload_sel
            .placement_at(new_sid, T_NEW_LAST_MS)
            .unwrap()
            .node_uid,
        NODE_B
    );
    assert!(workload_sel
        .placement_at(new_sid, T_HANDOFF_START)
        .is_none());
    assert!(workload_sel
        .placement_at(handoff_sid, T_NEW_LAST_MS)
        .is_none());
    assert_eq!(
        workload_sel
            .placement_at(handoff_sid, T_HANDOFF_START)
            .unwrap()
            .node_uid,
        NODE_C
    );
    assert!(workload_sel
        .placement_at(handoff_sid, T_HANDOFF_END)
        .is_none());
    // Same Pod name under OTHER_DEPLOY must not appear in WORKLOAD_DEPLOY selection at T_OTHER_MID.
    assert_eq!(
        workload_sel
            .placement_at(alias_sid, T_OLD_LATE)
            .unwrap()
            .pod_uid,
        POD_UID_OLD
    );
    assert_eq!(
        workload_sel
            .placement_at(alias_sid, T_NEW_MID)
            .unwrap()
            .pod_uid,
        POD_UID_NEW
    );
    assert!(workload_sel.placement_at(alias_sid, T_GAP_MID).is_none());
    assert!(workload_sel.placement_at(alias_sid, T_OTHER_MID).is_none());

    // Node queries partition the workload cleanly across NODE_A, NODE_B, and NODE_C.
    let node_a_sel = entity_history
        .select(
            &directory,
            scope_a,
            PINNED_WATERMARK,
            None,
            full_window,
            EntityQuery {
                entity: Entity::Node(NODE_A),
                metric: METRIC,
                labels: &[],
                max_bytes: ENTITY_BUDGET,
            },
        )
        .unwrap();
    let node_b_sel = entity_history
        .select(
            &directory,
            scope_a,
            PINNED_WATERMARK,
            None,
            full_window,
            EntityQuery {
                entity: Entity::Node(NODE_B),
                metric: METRIC,
                labels: &[],
                max_bytes: ENTITY_BUDGET,
            },
        )
        .unwrap();
    let node_c_sel = entity_history
        .select(
            &directory,
            scope_a,
            PINNED_WATERMARK,
            None,
            full_window,
            EntityQuery {
                entity: Entity::Node(NODE_C),
                metric: METRIC,
                labels: &[],
                max_bytes: ENTITY_BUDGET,
            },
        )
        .unwrap();
    assert_eq!(
        node_a_sel
            .placement_at(old_sid, T_OLD_LAST_MS)
            .unwrap()
            .pod_uid,
        POD_UID_OLD
    );
    assert!(node_a_sel.placement_at(old_sid, T_OLD_END).is_none());
    assert_eq!(
        node_b_sel
            .placement_at(new_sid, T_NEW_LAST_MS)
            .unwrap()
            .pod_uid,
        POD_UID_NEW
    );
    assert!(node_b_sel.placement_at(new_sid, T_HANDOFF_START).is_none());
    assert!(node_c_sel
        .placement_at(handoff_sid, T_NEW_LAST_MS)
        .is_none());
    assert_eq!(
        node_c_sel
            .placement_at(handoff_sid, T_HANDOFF_START)
            .unwrap()
            .pod_uid,
        POD_UID_HANDOFF
    );

    assert_eq!(
        entity_history
            .select(
                &directory,
                scope_b,
                PINNED_WATERMARK,
                None,
                full_window,
                EntityQuery {
                    entity: Entity::Deployment(WORKLOAD_DEPLOY),
                    metric: METRIC,
                    labels: &[],
                    max_bytes: ENTITY_BUDGET,
                },
            )
            .err(),
        Some(EntityError::ScopeMismatch),
        "{mode}: EntityHistory::select must reject other tenant scope"
    );

    // 3. PromEntityResolver attribution over the actual exported raw-millisecond series (re-encoded
    //    and decoded through `hourwing_remote`, without writing a custom parser).
    let primary_binding = PromBinding {
        owner: owner_a,
        metric: METRIC,
        cluster_label: "cluster",
        namespace_label: "namespace",
        pod_uid_labels: &["pod_uid"],
        pod_name_label: Some("pod"),
        // Service VIP / ordinary scrape instance is NOT a trusted direct Pod socket.
        direct_endpoint_label: None,
    };
    let resolver = PromEntityResolver::register(
        primary_binding,
        &pod_history,
        &entity_history,
        &directory,
        PINNED_WATERMARK,
    )
    .unwrap();
    let direct_endpoint_resolver = PromEntityResolver::register(
        PromBinding {
            direct_endpoint_label: Some("instance"),
            ..primary_binding
        },
        &pod_history,
        &entity_history,
        &directory,
        PINNED_WATERMARK,
    )
    .unwrap();

    let mut raw_exported = Vec::new();
    let mut series_order: Vec<LabelMap> = Vec::new();
    for (labels, points) in exported_a {
        let label_pairs: Vec<(&str, &str)> = labels
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        let samples: Vec<Sample> = points
            .iter()
            .map(|(&timestamp, &value)| Sample { timestamp, value })
            .collect();
        encode_series(&mut raw_exported, &label_pairs, &samples);
        series_order.push(labels.clone());
    }

    let mut resolved_by_series: BTreeMap<LabelMap, Vec<(PointResolution<'_>, f64)>> =
        BTreeMap::new();
    let mut vip_direct_results: Vec<PointResolution<'_>> = Vec::new();
    let mut series_idx = 0usize;
    let vip_map = canonical_label_map(vip_only_labels());
    for_each_series(&raw_exported, &mut SeriesBuf::default(), |buf| {
        let labels = series_order[series_idx].clone();
        series_idx += 1;
        // Cross-tenant caller must be rejected even on valid Tenant A exported bytes.
        assert_eq!(
            resolver.resolve_series(owner_b, buf, ENTITY_BUDGET),
            Err(EntityError::ScopeMismatch),
            "{mode}: PromEntityResolver must reject other tenant caller"
        );
        let points = resolver
            .resolve_series(owner_a, buf, ENTITY_BUDGET)
            .expect("resolve exported series");
        assert_eq!(points.len(), buf.samples.len());
        let paired: Vec<_> = points
            .into_iter()
            .zip(buf.samples.iter().map(|s| s.value))
            .collect();
        if labels == vip_map {
            vip_direct_results = direct_endpoint_resolver
                .resolve_series(owner_a, buf, ENTITY_BUDGET)
                .expect("resolve VIP series with direct endpoint binding");
        }
        resolved_by_series.insert(labels, paired);
        Ok(())
    })
    .unwrap();
    assert_eq!(series_idx, exported_a.len());

    // Exact per-point verification of every scenario requirement.
    let expected_old = PodPlacement {
        owner: owner_a,
        deployment_uid: WORKLOAD_DEPLOY,
        replica_set_uid: RS_V1,
        pod_uid: POD_UID_OLD,
        node_uid: NODE_A,
        pod: POD_NAME_REUSED,
        instance: IP_OLD,
        from_ms: T_OLD_START,
        until_ms: Some(T_OLD_END),
    };
    let expected_new = PodPlacement {
        owner: owner_a,
        deployment_uid: WORKLOAD_DEPLOY,
        replica_set_uid: RS_V2,
        pod_uid: POD_UID_NEW,
        node_uid: NODE_B,
        pod: POD_NAME_REUSED,
        instance: IP_NEW,
        from_ms: T_NEW_START,
        until_ms: Some(T_HANDOFF_START),
    };
    let expected_handoff = PodPlacement {
        owner: owner_a,
        deployment_uid: WORKLOAD_DEPLOY,
        replica_set_uid: RS_V2,
        pod_uid: POD_UID_HANDOFF,
        node_uid: NODE_C,
        pod: POD_NAME_HANDOFF,
        instance: IP_HANDOFF,
        from_ms: T_HANDOFF_START,
        until_ms: Some(T_HANDOFF_END),
    };
    let expected_other = PodPlacement {
        owner: owner_a,
        deployment_uid: OTHER_DEPLOY,
        replica_set_uid: RS_OTHER,
        pod_uid: POD_UID_OTHER,
        node_uid: NODE_A,
        pod: POD_NAME_REUSED,
        instance: IP_OLD,
        from_ms: T_OTHER_START,
        until_ms: Some(T_OTHER_END),
    };

    let check_series = |labels: &[(&str, &str)], expected: &[ExpectedPoint<'_>]| {
        let actual = &resolved_by_series[&canonical_label_map(labels)];
        assert_eq!(
            actual.len(),
            expected.len(),
            "{mode}: resolved point count mismatch for {labels:?}"
        );
        for (idx, ((res, _), &(exp_ts, exp_outcome))) in
            actual.iter().zip(expected.iter()).enumerate()
        {
            assert_eq!(
                *res,
                PointResolution {
                    source: Source::Sample(idx),
                    timestamp_ms: exp_ts,
                    placement: exp_outcome,
                },
                "{mode}: resolution mismatch for {labels:?} at idx={idx}"
            );
        }
    };

    check_series(
        old_uid_labels(),
        &[
            (T_OLD_BEFORE, Ok((Evidence::PodUid, expected_old))),
            (T_OLD_LATE, Ok((Evidence::PodUid, expected_old))),
            (T_OLD_LAST_MS, Ok((Evidence::PodUid, expected_old))),
            (T_OLD_END, Err(Unresolved::HistoryGap)),
            (T_GAP_LATE, Err(Unresolved::HistoryGap)),
            (T_NEW_CONFLICT, Err(Unresolved::PodUidConflict)),
            (T_OTHER_MID, Err(Unresolved::PodUidConflict)),
        ],
    );
    check_series(
        new_uid_labels(),
        &[
            (T_NEW_START, Ok((Evidence::PodUid, expected_new))),
            (T_NEW_MID, Ok((Evidence::PodUid, expected_new))),
            (T_NEW_LAST_MS, Ok((Evidence::PodUid, expected_new))),
            (T_HANDOFF_START, Err(Unresolved::HistoryGap)),
        ],
    );
    check_series(
        handoff_uid_labels(),
        &[
            (T_NEW_LAST_MS, Err(Unresolved::HistoryGap)),
            (T_HANDOFF_START, Ok((Evidence::PodUid, expected_handoff))),
            (T_HANDOFF_MID, Ok((Evidence::PodUid, expected_handoff))),
            (T_HANDOFF_END, Err(Unresolved::HistoryGap)),
        ],
    );
    check_series(
        alias_only_labels(),
        &[
            (T_OLD_BEFORE, Ok((Evidence::PodName, expected_old))),
            (T_OLD_LATE, Ok((Evidence::PodName, expected_old))),
            (T_OLD_END, Err(Unresolved::HistoryGap)),
            (T_GAP_MID, Err(Unresolved::HistoryGap)),
            (T_NEW_MID, Ok((Evidence::PodName, expected_new))),
            (T_HANDOFF_START, Err(Unresolved::HistoryGap)),
            (T_OTHER_MID, Ok((Evidence::PodName, expected_other))),
        ],
    );
    check_series(
        other_workload_labels(),
        &[(T_OTHER_MID, Ok((Evidence::PodUid, expected_other)))],
    );
    check_series(
        vip_only_labels(),
        &[
            (T_OLD_BEFORE, Err(Unresolved::NoTrustedIdentity)),
            (T_NEW_MID, Err(Unresolved::NoTrustedIdentity)),
        ],
    );
    assert_eq!(
        vip_direct_results,
        vec![
            PointResolution {
                source: Source::Sample(0),
                timestamp_ms: T_OLD_BEFORE,
                placement: Err(Unresolved::HistoryGap),
            },
            PointResolution {
                source: Source::Sample(1),
                timestamp_ms: T_NEW_MID,
                placement: Err(Unresolved::HistoryGap),
            },
        ],
        "{mode}: Service VIP must never attribute even when direct_endpoint_label is set"
    );

    // Build canonical workload summary across all exported Tenant A points.
    let mut workload_timeline: BTreeMap<(i64, String, String), Vec<u64>> = BTreeMap::new();
    let mut unresolved_counts: BTreeMap<&'static str, usize> = BTreeMap::new();
    let mut exported_point_count = 0usize;
    for points in resolved_by_series.values() {
        for &(res, value) in points {
            exported_point_count += 1;
            match res.placement {
                Ok((_, placement)) if placement.deployment_uid == WORKLOAD_DEPLOY => {
                    workload_timeline
                        .entry((
                            res.timestamp_ms,
                            placement.node_uid.to_owned(),
                            placement.pod_uid.to_owned(),
                        ))
                        .or_default()
                        .push(value.to_bits());
                }
                Ok((_, placement)) => {
                    assert_eq!(placement.deployment_uid, OTHER_DEPLOY);
                }
                Err(reason) => {
                    *unresolved_counts
                        .entry(unresolved_name(reason))
                        .or_default() += 1;
                }
            }
        }
    }
    for vals in workload_timeline.values_mut() {
        vals.sort_unstable();
    }

    // Prove no timestamp in WORKLOAD_DEPLOY is attributed to two different hosts/pods.
    let mut owner_by_ts: BTreeMap<i64, (&str, &str)> = BTreeMap::new();
    for (ts, node_uid, pod_uid) in workload_timeline.keys() {
        if let Some(prev) = owner_by_ts.insert(*ts, (node_uid.as_str(), pod_uid.as_str())) {
            panic!(
                "{mode}: double-counted workload attribution at ts={ts}: prev={prev:?} cur=({node_uid}, {pod_uid})"
            );
        }
    }
    assert_eq!(owner_by_ts.get(&T_OLD_BEFORE), Some(&(NODE_A, POD_UID_OLD)));
    assert_eq!(owner_by_ts.get(&T_OLD_LATE), Some(&(NODE_A, POD_UID_OLD)));
    assert_eq!(
        owner_by_ts.get(&T_OLD_LAST_MS),
        Some(&(NODE_A, POD_UID_OLD))
    );
    assert!(!owner_by_ts.contains_key(&T_OLD_END));
    assert!(!owner_by_ts.contains_key(&T_GAP_LATE));
    assert!(!owner_by_ts.contains_key(&T_GAP_MID));
    assert_eq!(owner_by_ts.get(&T_NEW_START), Some(&(NODE_B, POD_UID_NEW)));
    assert_eq!(owner_by_ts.get(&T_NEW_MID), Some(&(NODE_B, POD_UID_NEW)));
    assert_eq!(
        owner_by_ts.get(&T_NEW_LAST_MS),
        Some(&(NODE_B, POD_UID_NEW))
    );
    assert_eq!(
        owner_by_ts.get(&T_HANDOFF_START),
        Some(&(NODE_C, POD_UID_HANDOFF))
    );
    assert_eq!(
        owner_by_ts.get(&T_HANDOFF_MID),
        Some(&(NODE_C, POD_UID_HANDOFF))
    );
    assert!(!owner_by_ts.contains_key(&T_HANDOFF_END));
    assert!(!owner_by_ts.contains_key(&T_OTHER_MID));

    assert_eq!(
        exported_point_count, 25,
        "{mode}: total exported point count"
    );
    assert_eq!(
        unresolved_counts,
        BTreeMap::from([
            ("HistoryGap", 8),
            ("NoTrustedIdentity", 2),
            ("PodUidConflict", 2),
        ]),
        "{mode}: unresolved classification counts mismatch"
    );

    ModeSummary {
        exported_series_count: exported_a.len(),
        exported_point_count,
        workload_timeline,
        unresolved_counts,
    }
}

fn send_invalid_unacked_write(mode: &str, node: &Node, unacked: &mut Vec<(LabelMap, i64, f64)>) {
    let mut raw = Vec::new();
    // Duplicate "pod" label triggers deterministic HTTP 400 validation rejection (never 204).
    let invalid_labels = [
        ("__name__", METRIC),
        ("cluster", CLUSTER),
        ("namespace", NAMESPACE),
        ("pod", POD_NAME_REUSED),
        ("pod", POD_NAME_REUSED),
        ("pod_uid", POD_UID_OLD),
        ("instance", IP_OLD),
    ];
    encode_series(
        &mut raw,
        &invalid_labels,
        &[Sample {
            timestamp: T_UNACKED_INVALID,
            value: VAL_UNACKED_INVALID,
        }],
    );
    let body = snappy_compress(&raw);
    let path = format!("{TENANT_A_ROUTE}/api/v1/write");
    let (status, reply) = node
        .http("POST", &path, &body)
        .expect("invalid write HTTP reply");
    assert_eq!(
        status,
        400,
        "{mode}: duplicate-label write must be rejected with HTTP 400, got {status}: {}",
        String::from_utf8_lossy(&reply)
    );
    unacked.push((
        canonical_label_map(old_uid_labels()),
        T_UNACKED_INVALID,
        VAL_UNACKED_INVALID,
    ));
}

fn unavailable_unacked_body() -> Vec<u8> {
    encode_batch(&[SeriesSpec {
        labels: old_uid_labels(),
        samples: &[(T_UNACKED_UNAVAILABLE, VAL_UNACKED_UNAVAILABLE)],
    }])
}

fn run_single_node_mode() -> ModeSummary {
    let mode = "single-node";
    let temp = tempfile::tempdir().unwrap();
    let (mut node, server) = single_node(temp.path());
    launch(&mut node, &server, "service-history-first.log");
    wait_for_ready_ingresses(std::slice::from_ref(&node));

    let status = fetch_cluster_status(&node);
    assert_eq!(status["replication_factor"], 1);
    assert_eq!(status["raft"]["members"], json!([1]));

    register_route_with_retry(&node, TENANT_A_ROUTE);
    register_route_with_retry(&node, TENANT_B_ROUTE);
    let scope_a = resolve_scope_id(std::slice::from_ref(&node), TENANT_A_KEY);
    let scope_b = resolve_scope_id(std::slice::from_ref(&node), TENANT_B_KEY);
    assert_ne!(scope_a, scope_b);
    assert!(!scope_a.is_reserved() && !scope_b.is_reserved());

    // Confirm server exposes no native entity query HTTP endpoint (client correlation is opt-in).
    let (entity_status, _) = node
        .http(
            "GET",
            &format!("{TENANT_A_ROUTE}/api/v1/entity/history"),
            &[],
        )
        .unwrap();
    assert_eq!(
        entity_status, 404,
        "{mode}: native entity API must be absent"
    );

    let mut acked_a = SeriesLedger::new();
    let mut acked_b = SeriesLedger::new();
    let mut unacked_a = Vec::new();

    for batch in tenant_a_batches() {
        write_acked_batch(&node, TENANT_A_ROUTE, &batch, &mut acked_a);
    }
    write_acked_batch(&node, TENANT_B_ROUTE, &tenant_b_batch(), &mut acked_b);
    send_invalid_unacked_write(mode, &node, &mut unacked_a);

    // Attempt a write while the single-node process is stopped -> unacknowledged transport error.
    node.kill();
    let down_reply = node.http(
        "POST",
        &format!("{TENANT_A_ROUTE}/api/v1/write"),
        &unavailable_unacked_body(),
    );
    assert!(
        down_reply.is_err(),
        "{mode}: write to stopped single node must fail unacknowledged: {down_reply:?}"
    );
    unacked_a.push((
        canonical_label_map(old_uid_labels()),
        T_UNACKED_UNAVAILABLE,
        VAL_UNACKED_UNAVAILABLE,
    ));

    // Restart the same single-node directory (no cluster conversion) and verify raw export parity.
    launch(&mut node, &server, "service-history-restart.log");
    wait_for_ready_ingresses(std::slice::from_ref(&node));

    let exported_a = export_raw_series(&node, TENANT_A_ROUTE);
    let exported_b = export_raw_series(&node, TENANT_B_ROUTE);
    assert_ledger_matches(mode, TENANT_A_ROUTE, &exported_a, &acked_a);
    assert_ledger_matches(mode, TENANT_B_ROUTE, &exported_b, &acked_b);
    assert_unacked_absent(mode, &exported_a, &unacked_a);

    verify_client_history_correlation(mode, scope_a, scope_b, &exported_a)
}

fn run_three_node_mode() -> ModeSummary {
    let mode = "three-node";
    let temp = tempfile::tempdir().unwrap();
    let (mut nodes, _tls, config) =
        start_nodes(temp.path(), json!({"cluster": "m3-service-history"}));
    wait_for_ready_ingresses(&nodes);
    eventually("three-node Raft leader and initial catalog ready", || {
        let states: Vec<_> = nodes
            .iter()
            .map(|n| n.status().ok())
            .collect::<Option<_>>()?;
        let leader = states[0]["raft"]["leader"].as_u64()?;
        states
            .iter()
            .all(|s| {
                s["raft"]["leader"] == leader
                    && s["raft"]["catalog_version"].as_u64() >= Some(2)
                    && s["raft"]["members"] == json!([1, 2, 3])
            })
            .then_some(())
    });

    let status = fetch_cluster_status(&nodes[0]);
    assert_eq!(status["replication_factor"], 2);
    assert_eq!(status["raft"]["members"], json!([1, 2, 3]));

    register_route_with_retry(&nodes[0], TENANT_A_ROUTE);
    register_route_with_retry(&nodes[1], TENANT_B_ROUTE);
    let scope_a = resolve_scope_id(&nodes, TENANT_A_KEY);
    let scope_b = resolve_scope_id(&nodes, TENANT_B_KEY);
    assert_ne!(scope_a, scope_b);
    assert!(!scope_a.is_reserved() && !scope_b.is_reserved());

    // Confirm server exposes no native entity query HTTP endpoint (client correlation is opt-in).
    let (entity_status, _) = nodes[0]
        .http(
            "GET",
            &format!("{TENANT_A_ROUTE}/api/v1/entity/history"),
            &[],
        )
        .unwrap();
    assert_eq!(
        entity_status, 404,
        "{mode}: native entity API must be absent"
    );

    let mut acked_a = SeriesLedger::new();
    let mut acked_b = SeriesLedger::new();
    let mut unacked_a = Vec::new();

    for (idx, batch) in tenant_a_batches().into_iter().enumerate() {
        write_acked_batch(
            &nodes[idx % nodes.len()],
            TENANT_A_ROUTE,
            &batch,
            &mut acked_a,
        );
    }
    write_acked_batch(&nodes[2], TENANT_B_ROUTE, &tenant_b_batch(), &mut acked_b);
    send_invalid_unacked_write(mode, &nodes[1], &mut unacked_a);

    // Stop two of three nodes so RF=2 cannot obtain a two-disk acknowledgement -> fail-closed.
    nodes[1].kill();
    nodes[2].kill();
    let fail_closed = nodes[0].http(
        "POST",
        &format!("{TENANT_A_ROUTE}/api/v1/write"),
        &unavailable_unacked_body(),
    );
    if let Ok((status, body)) = fail_closed {
        assert_eq!(
            status,
            503,
            "{mode}: lone surviving node must refuse RF=2 write with HTTP 503, got {status}: {}",
            String::from_utf8_lossy(&body)
        );
    }
    unacked_a.push((
        canonical_label_map(old_uid_labels()),
        T_UNACKED_UNAVAILABLE,
        VAL_UNACKED_UNAVAILABLE,
    ));

    // Restart both stopped nodes and verify cluster-wide raw export agreement on every ingress.
    nodes[1].start(&config, false);
    nodes[2].start(&config, false);
    wait_for_ready_ingresses(&nodes);
    eventually("three-node cluster rejoined with leader", || {
        let states: Vec<_> = nodes
            .iter()
            .map(|n| n.status().ok())
            .collect::<Option<_>>()?;
        let leader = states[0]["raft"]["leader"].as_u64()?;
        states
            .iter()
            .all(|s| s["raft"]["leader"] == leader && s["raft"]["members"] == json!([1, 2, 3]))
            .then_some(())
    });

    let exported_a = export_raw_series(&nodes[0], TENANT_A_ROUTE);
    for node in &nodes {
        let per_node_a = export_raw_series(node, TENANT_A_ROUTE);
        let per_node_b = export_raw_series(node, TENANT_B_ROUTE);
        assert_ledger_matches(mode, TENANT_A_ROUTE, &per_node_a, &acked_a);
        assert_ledger_matches(mode, TENANT_B_ROUTE, &per_node_b, &acked_b);
        assert_unacked_absent(mode, &per_node_a, &unacked_a);
        assert_eq!(
            per_node_a, exported_a,
            "{mode}: raw export disagreed between node 1 and node {}",
            node.id
        );
    }

    verify_client_history_correlation(mode, scope_a, scope_b, &exported_a)
}

#[test]
fn service_cross_host_history_matches_export_in_single_and_three_node_modes() {
    // Run single-node and three-node modes strictly serially against the same truth dataset.
    let single_summary = run_single_node_mode();
    let cluster_summary = run_three_node_mode();
    assert_eq!(
        single_summary, cluster_summary,
        "single-node and three-node modes must produce identical attributed service history"
    );
}
