// SPDX-License-Identifier: Apache-2.0
//! M3 dual-source confirmed metric attribution across full on-disk restart (item 194;
//! `HOURWING-PLAN.md` §2.1 and §6 2026-12-26 exception).
//!
//! Scope and boundaries:
//! - Uses one real three-process RF=2 cluster (`start_nodes`) and one full same-disk restart.
//! - Keeps protocol write confirmation, Pod attribution, and observation identity strictly
//!   separate:
//!   1. Write confirmation requires `HTTP 204` on `/api/v1/write` (Remote Write 1.0) and
//!      `HTTP 200` with an empty `{}` response (no `partialSuccess`) on
//!      `/api/v1/otlp/v1/metrics`. OTLP `partialSuccess`, HTTP 400/415 rejections, HTTP 503/504
//!      quorum failures, and transport/timeout failures are never treated as confirmed evidence.
//!   2. Raw `/api/v1/export` readback before and after restart verifies the exact persisted
//!      millisecond samples and real OTLP-converted labels (including sanitized attribute names,
//!      `job`/`instance`, and `target_info`), while offline attribution replays the preserved
//!      original RW1 protobuf, original OTLP JSON (with full nanosecond precision), pre-declared
//!      `DeclaredPair` coordinates, and one authorized `PodVersion` history via `MetricHistory`
//!      and `MetricResolver`.
//!   3. `MetricResolver` is default-off and registered with explicit Pod UID labels only (no
//!      Pod-name or endpoint alias fallback). Even `Outcome::SamePod` makes no claim of shared
//!      instrument/observation identity and performs no automatic cross-source merging.
//! - The external `ReplicaSeriesDirectory` passed to `MetricResolver::register` is a client-side
//!   view built exclusively from canonical labels returned by real `/api/v1/export`. Its
//!   client-local `SeriesId`, `TabletId`, and `ReadWatermark` are synthetic view coordinates,
//!   never server-side ground truth.
//! - Local single-host offline analysis only: does not provide a server-side native entity query
//!   endpoint (probed as `404`), and does not cover collectors, cross-host setups, performance
//!   claims, or the formal `EC-G1` gate.

use super::*;
use hourwing_tablet_contract::entity_events::{PathVersions, PodAttributes, PodVersion};
use hourwing_tablet_contract::entity_resolution::{
    Authorized, CompareError, DeclaredPair, Limits, MetricHistory, MetricResolver, OtlpInput,
    Outcome, PairCheck, Report,
};
use hourwing_tablet_contract::series::entity::{EntityError, EntityScope, PodPlacement};
use hourwing_tablet_contract::series::otlp_entity as otlp;
use hourwing_tablet_contract::series::prom_entity::{self as prom, Evidence, PromBinding, Source};
use hourwing_tablet_contract::{
    Epoch, OriginSeq, ReadWatermark, ReplicaSeriesDirectory, SeriesDef, SeriesId, SlotId,
    SlotRange, TabletId, TabletSeq, TimeRange,
};

#[path = "metric_resolution/rw2.rs"]
mod rw2;

const TENANT_A_KEY: &str = "m3-dual-a:checkout";
const TENANT_A_ROUTE: &str = "/r/m3-dual-a:checkout";
const TENANT_B_KEY: &str = "m3-dual-b:checkout";
const TENANT_B_ROUTE: &str = "/r/m3-dual-b:checkout";

const CLUSTER: &str = "prod-east";
const NAMESPACE: &str = "checkout";

// Distinct, non-overlapping metric names so RW1 and OTLP writes never overwrite each other.
const PROM_METRIC: &str = "m3_prom_checkout_inflight";
const OTLP_METRIC_RAW: &str = "checkout.otlp.active";
const OTLP_METRIC_EXPORTED: &str = "checkout_otlp_active";
const OTLP_UNMAPPED_RAW: &str = "checkout.otlp.unmapped";
const OTLP_UNMAPPED_EXPORTED: &str = "checkout_otlp_unmapped";
const OTLP_PARTIAL_VALID_RAW: &str = "checkout.otlp.partial_probe";
const OTLP_PARTIAL_DELTA_RAW: &str = "checkout.otlp.partial_delta";
const OTLP_PARTIAL_DELTA_EXPORTED: &str = "checkout_otlp_partial_delta_total";
const OTLP_JOB: &str = "checkout-otlp";
const OTLP_PARTIAL_JOB: &str = "checkout-otlp-partial";

const DEPLOY_CHECKOUT: &str = "deploy-checkout";
const DEPLOY_WORKER: &str = "deploy-worker";
const RS_V1: &str = "rs-checkout-v1";
const RS_V2: &str = "rs-checkout-v2";
const RS_WORKER: &str = "rs-worker-v1";
const NODE_A: &str = "node-host-a";
const NODE_B: &str = "node-host-b";
const NODE_X: &str = "node-host-x";

const POD_NAME_REUSED: &str = "checkout-0";
const POD_NAME_OTHER: &str = "checkout-worker-0";
const POD_UID_OLD: &str = "pod-uid-old-a";
const POD_UID_OTHER: &str = "pod-uid-other-x";
const POD_UID_NEW: &str = "pod-uid-new-b";

const IP_REUSED_ADDR: &str = "10.244.1.10";
const IP_REUSED_ENDPOINT: &str = "10.244.1.10:8080";
const IP_OTHER_ADDR: &str = "10.244.1.20";
const IP_OTHER_ENDPOINT: &str = "10.244.1.20:8080";

const RES_OLD: &str = "res-old-a";
const RES_OTHER: &str = "res-other-x";
const RES_MISSING_UID: &str = "res-missing-uid";
const RES_NEW: &str = "res-new-b";
const RES_STALE_REUSED: &str = "res-stale-reused-ip";

// Witnessed half-open placement intervals relative to TIME_MS.
const T_OLD_START: i64 = TIME_MS + 10_000;
const T_OLD_END: i64 = TIME_MS + 20_000;
const T_NEW_START: i64 = TIME_MS + 30_000;
const T_NEW_END: i64 = TIME_MS + 40_000;

// Confirmed observation timestamps (non-round milliseconds verify exact raw export fidelity).
const T_SAME_POD_OLD: i64 = TIME_MS + 12_345;
const T_UID_CONFLICT_OTHER: i64 = TIME_MS + 13_456;
const T_SUBMS_OLD_MS: i64 = TIME_MS + 14_567;
const SUBMS_OFFSET_NS: u64 = 321_987;
const T_DIFF_TIME_PROM: i64 = TIME_MS + 15_678;
const T_DIFF_TIME_OTLP: i64 = TIME_MS + 15_679;
const T_UNDECLARED_SAME_POD: i64 = TIME_MS + 16_789;
const T_RW1_ONLY_UNPAIRED: i64 = TIME_MS + 17_890;
const T_OTLP_MISSING_UID: i64 = TIME_MS + 18_111;
const T_UNMAPPED_METRIC: i64 = TIME_MS + 18_555;
const T_OTLP_ONLY_UNPAIRED: i64 = TIME_MS + 19_123;
const T_GAP_BOTH: i64 = TIME_MS + 25_123;
const T_SAME_POD_NEW_REUSED_IP: i64 = TIME_MS + 32_345;
const T_REUSED_IP_NO_UID: i64 = TIME_MS + 33_333;
const T_UID_CONFLICT_REUSED_IP: i64 = TIME_MS + 35_432;

// Negative / unconfirmed sentinel timestamps and values.
const T_PARTIAL_VALID: i64 = TIME_MS + 14_100;
const T_PARTIAL_DELTA: i64 = TIME_MS + 14_200;
const T_UNCONFIRMED_RW1_BAD: i64 = TIME_MS + 14_300;
const T_UNCONFIRMED_OTLP_BAD: i64 = TIME_MS + 14_400;
const T_UNCONFIRMED_RW1_UNAVAIL: i64 = TIME_MS + 14_500;
const T_UNCONFIRMED_OTLP_UNAVAIL: i64 = TIME_MS + 14_600;
const T_UNCONFIRMED_DOWN: i64 = TIME_MS + 14_700;

const VAL_UNDECLARED_SHARED: f64 = 555.0;
const VAL_PARTIAL_DELTA: f64 = 602.0;
const VAL_UNCONFIRMED_RW1_BAD: f64 = 7_777.0;
const VAL_UNCONFIRMED_OTLP_BAD: f64 = 8_881.0;
const VAL_UNCONFIRMED_RW1_UNAVAIL: f64 = 8_888.0;
const VAL_UNCONFIRMED_OTLP_UNAVAIL: f64 = 8_889.0;
const VAL_UNCONFIRMED_DOWN: f64 = 8_890.0;
const VAL_TENANT_B_RW1: f64 = 9_101.0;
const VAL_TENANT_B_OTLP: f64 = 9_202.0;

const ENTITY_BUDGET: usize = 1 << 20;
const COMPARE_LIMITS: Limits = Limits {
    max_input_bytes: 256 << 10,
    max_points: 8192,
    max_bytes: ENTITY_BUDGET,
};

// Client-view synthetic coordinates used only to construct the local ReplicaSeriesDirectory
// projection from real `/api/v1/export` canonical labels; never treated as server values.
const CLIENT_VIEW_TABLET_ID: TabletId = TabletId(1);
const CLIENT_VIEW_WATERMARK: ReadWatermark = ReadWatermark::new(Epoch(1), TabletSeq(1));

type LabelMap = BTreeMap<String, String>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ExportValue {
    Float(u64),
    Null,
}

type SeriesLedger = BTreeMap<LabelMap, BTreeMap<i64, ExportValue>>;

struct RwSeriesSpec {
    labels: &'static [(&'static str, &'static str)],
    samples: &'static [(i64, f64)],
}

struct OtlpPointSpec {
    case_id: &'static str,
    time_unix_nano: u64,
    value: f64,
}

struct OtlpMetricSpec {
    raw_name: &'static str,
    exported_name: &'static str,
    points: &'static [OtlpPointSpec],
}

struct OtlpResourceSpec {
    service_instance_id: &'static str,
    pod_uid: Option<&'static str>,
    pod_name: &'static str,
    pod_ip: &'static str,
    metrics: &'static [OtlpMetricSpec],
}

#[derive(Clone, Copy)]
struct ConfirmedInputs<'a> {
    raw_rw1: &'a [u8],
    raw_otlp_json: &'a [u8],
    declarations: &'a [DeclaredPair],
}

struct ExpectedOtlpRow<'a> {
    resource_index: usize,
    metric_index: usize,
    point_index: usize,
    time_unix_nano: u64,
    registered_metric: bool,
    placement: Result<&'a PodPlacement<'a>, otlp::Unresolved>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct OwnedPromRow {
    series_index: usize,
    source: Source,
    timestamp_ms: i64,
    registered_metric: bool,
    placement: Result<(Evidence, String, String, String), prom::Unresolved>,
    pair: Option<PairCheck>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct OwnedOtlpRow {
    resource_index: usize,
    scope_index: usize,
    metric_index: usize,
    point_index: usize,
    time_unix_nano: u64,
    registered_metric: bool,
    placement: Result<(String, String, String), otlp::Unresolved>,
    pair: Option<PairCheck>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct AttributionSnapshot {
    scope: ScopeId,
    prometheus: Vec<OwnedPromRow>,
    otlp: Vec<OwnedOtlpRow>,
}

const fn ms_to_ns(ms: i64) -> u64 {
    (ms as u64) * 1_000_000
}

fn label_map(pairs: &[(&str, &str)]) -> LabelMap {
    pairs
        .iter()
        .map(|&(k, v)| (k.to_owned(), v.to_owned()))
        .collect()
}

fn rw1_series_specs() -> [RwSeriesSpec; 3] {
    [
        // Series 0: explicit OLD pod_uid with reused endpoint across valid, conflict,
        // submillisecond, different-time, undeclared, missing-counterpart, unmapped, and gap cases.
        RwSeriesSpec {
            labels: &[
                ("__name__", PROM_METRIC),
                ("cluster", CLUSTER),
                ("instance", IP_REUSED_ENDPOINT),
                ("namespace", NAMESPACE),
                ("pod_uid", POD_UID_OLD),
                ("stream", "old_uid"),
            ],
            samples: &[
                (T_SAME_POD_OLD, 101.0),
                (T_UID_CONFLICT_OTHER, 102.0),
                (T_SUBMS_OLD_MS, 103.0),
                (T_DIFF_TIME_PROM, 104.0),
                (T_UNDECLARED_SAME_POD, VAL_UNDECLARED_SHARED),
                (T_RW1_ONLY_UNPAIRED, 106.0),
                (T_OTLP_MISSING_UID, 107.0),
                (T_UNMAPPED_METRIC, 108.0),
                (T_GAP_BOTH, 109.0),
            ],
        },
        // Series 1: explicit NEW pod_uid after IP reuse.
        RwSeriesSpec {
            labels: &[
                ("__name__", PROM_METRIC),
                ("cluster", CLUSTER),
                ("instance", IP_REUSED_ENDPOINT),
                ("namespace", NAMESPACE),
                ("pod_uid", POD_UID_NEW),
                ("stream", "new_uid_reused_ip"),
            ],
            samples: &[
                (T_SAME_POD_NEW_REUSED_IP, 121.0),
                (T_UID_CONFLICT_REUSED_IP, 122.0),
            ],
        },
        // Series 2: reused IP + pod name WITHOUT pod_uid (must stay NoTrustedIdentity under
        // explicit-UID-only binding, never falling back to IP or Pod name).
        RwSeriesSpec {
            labels: &[
                ("__name__", PROM_METRIC),
                ("cluster", CLUSTER),
                ("instance", IP_REUSED_ENDPOINT),
                ("namespace", NAMESPACE),
                ("pod", POD_NAME_REUSED),
                ("stream", "reused_ip_no_uid"),
            ],
            samples: &[(T_REUSED_IP_NO_UID, 131.0)],
        },
    ]
}

const OTLP_RESOURCE_SPECS: &[OtlpResourceSpec] = &[
    // Resource 0: OLD Pod A with registered metric + unmapped metric.
    OtlpResourceSpec {
        service_instance_id: RES_OLD,
        pod_uid: Some(POD_UID_OLD),
        pod_name: POD_NAME_REUSED,
        pod_ip: IP_REUSED_ADDR,
        metrics: &[
            OtlpMetricSpec {
                raw_name: OTLP_METRIC_RAW,
                exported_name: OTLP_METRIC_EXPORTED,
                points: &[
                    OtlpPointSpec {
                        case_id: "same_pod_old",
                        time_unix_nano: ms_to_ns(T_SAME_POD_OLD),
                        value: 201.0,
                    },
                    OtlpPointSpec {
                        case_id: "subms_old",
                        time_unix_nano: ms_to_ns(T_SUBMS_OLD_MS) + SUBMS_OFFSET_NS,
                        value: 203.0,
                    },
                    OtlpPointSpec {
                        case_id: "diff_time_old",
                        time_unix_nano: ms_to_ns(T_DIFF_TIME_OTLP),
                        value: 204.0,
                    },
                    OtlpPointSpec {
                        case_id: "undeclared_same_pod",
                        time_unix_nano: ms_to_ns(T_UNDECLARED_SAME_POD),
                        value: VAL_UNDECLARED_SHARED,
                    },
                    OtlpPointSpec {
                        case_id: "otlp_only_unpaired",
                        time_unix_nano: ms_to_ns(T_OTLP_ONLY_UNPAIRED),
                        value: 206.0,
                    },
                    OtlpPointSpec {
                        case_id: "gap_old",
                        time_unix_nano: ms_to_ns(T_GAP_BOTH),
                        value: 209.0,
                    },
                ],
            },
            OtlpMetricSpec {
                raw_name: OTLP_UNMAPPED_RAW,
                exported_name: OTLP_UNMAPPED_EXPORTED,
                points: &[OtlpPointSpec {
                    case_id: "unmapped_metric_old",
                    time_unix_nano: ms_to_ns(T_UNMAPPED_METRIC),
                    value: 208.0,
                }],
            },
        ],
    },
    // Resource 1: concurrent live OTHER Pod X for opposite-UID conflict.
    OtlpResourceSpec {
        service_instance_id: RES_OTHER,
        pod_uid: Some(POD_UID_OTHER),
        pod_name: POD_NAME_OTHER,
        pod_ip: IP_OTHER_ADDR,
        metrics: &[OtlpMetricSpec {
            raw_name: OTLP_METRIC_RAW,
            exported_name: OTLP_METRIC_EXPORTED,
            points: &[OtlpPointSpec {
                case_id: "uid_conflict_other",
                time_unix_nano: ms_to_ns(T_UID_CONFLICT_OTHER),
                value: 202.0,
            }],
        }],
    },
    // Resource 2: confirmed OTLP resource missing k8s.pod.uid (attribution unresolved).
    OtlpResourceSpec {
        service_instance_id: RES_MISSING_UID,
        pod_uid: None,
        pod_name: POD_NAME_REUSED,
        pod_ip: IP_REUSED_ADDR,
        metrics: &[OtlpMetricSpec {
            raw_name: OTLP_METRIC_RAW,
            exported_name: OTLP_METRIC_EXPORTED,
            points: &[OtlpPointSpec {
                case_id: "missing_uid_old",
                time_unix_nano: ms_to_ns(T_OTLP_MISSING_UID),
                value: 207.0,
            }],
        }],
    },
    // Resource 3: NEW Pod B after IP reuse.
    OtlpResourceSpec {
        service_instance_id: RES_NEW,
        pod_uid: Some(POD_UID_NEW),
        pod_name: POD_NAME_REUSED,
        pod_ip: IP_REUSED_ADDR,
        metrics: &[OtlpMetricSpec {
            raw_name: OTLP_METRIC_RAW,
            exported_name: OTLP_METRIC_EXPORTED,
            points: &[
                OtlpPointSpec {
                    case_id: "same_pod_new_reused_ip",
                    time_unix_nano: ms_to_ns(T_SAME_POD_NEW_REUSED_IP),
                    value: 221.0,
                },
                OtlpPointSpec {
                    case_id: "ip_only_prom_vs_otlp_uid",
                    time_unix_nano: ms_to_ns(T_REUSED_IP_NO_UID),
                    value: 231.0,
                },
            ],
        }],
    },
    // Resource 4: stale OLD UID claiming reused IP and Pod name during NEW Pod's interval.
    OtlpResourceSpec {
        service_instance_id: RES_STALE_REUSED,
        pod_uid: Some(POD_UID_OLD),
        pod_name: POD_NAME_REUSED,
        pod_ip: IP_REUSED_ADDR,
        metrics: &[OtlpMetricSpec {
            raw_name: OTLP_METRIC_RAW,
            exported_name: OTLP_METRIC_EXPORTED,
            points: &[OtlpPointSpec {
                case_id: "uid_conflict_reused_ip",
                time_unix_nano: ms_to_ns(T_UID_CONFLICT_REUSED_IP),
                value: 222.0,
            }],
        }],
    },
];

fn otlp_resource_specs() -> &'static [OtlpResourceSpec] {
    OTLP_RESOURCE_SPECS
}

fn predeclared_pairs() -> [DeclaredPair; 10] {
    let pair =
        |series_index, sample_index, resource_index, metric_index, point_index| DeclaredPair {
            series_index,
            source: Source::Sample(sample_index),
            resource_index,
            scope_index: 0,
            metric_index,
            point_index,
        };
    [
        pair(0, 0, 0, 0, 0), // 0: SamePod (OLD_POD)
        pair(0, 1, 1, 0, 0), // 1: UidConflict (OLD_POD vs OTHER_POD)
        pair(0, 2, 0, 0, 1), // 2: Submillisecond (same exported ms, +321_987 ns in OTLP)
        pair(0, 3, 0, 0, 2), // 3: DifferentTime (1 ms apart)
        pair(0, 6, 2, 0, 0), // 4: PrometheusOnly (OTLP missing k8s.pod.uid)
        pair(0, 7, 0, 1, 0), // 5: UnmappedMetric (OTLP checkout.otlp.unmapped)
        pair(0, 8, 0, 0, 5), // 6: NeitherResolved (HistoryGap on both sides)
        pair(1, 0, 3, 0, 0), // 7: SamePod after IP reuse (NEW_POD)
        pair(1, 1, 4, 0, 0), // 8: UidConflict after IP reuse (NEW_POD vs stale OLD UID)
        pair(2, 0, 3, 0, 1), // 9: OtlpOnly (RW1 reused IP+name without UID vs OTLP NEW_POD)
    ]
}

fn build_confirmed_rw1_payload() -> (Vec<u8>, SeriesLedger) {
    let mut raw = Vec::new();
    let mut expected = SeriesLedger::new();
    for spec in rw1_series_specs() {
        let samples: Vec<Sample> = spec
            .samples
            .iter()
            .map(|&(timestamp, value)| Sample { timestamp, value })
            .collect();
        encode_series(&mut raw, spec.labels, &samples);
        let entry = expected.entry(label_map(spec.labels)).or_default();
        for &(ts, val) in spec.samples {
            assert!(
                entry
                    .insert(ts, ExportValue::Float(val.to_bits()))
                    .is_none(),
                "duplicate RW1 timestamp {ts}"
            );
        }
    }
    (raw, expected)
}

fn otlp_string_attr(key: &str, value: &str) -> Value {
    json!({"key": key, "value": {"stringValue": value}})
}

fn build_confirmed_otlp_payload() -> (Vec<u8>, SeriesLedger, SeriesLedger, SeriesLedger) {
    let mut resource_metrics = Vec::new();
    let mut expected_active = SeriesLedger::new();
    let mut expected_unmapped = SeriesLedger::new();
    let mut expected_target_info = SeriesLedger::new();

    for res in otlp_resource_specs() {
        let mut attrs = vec![
            otlp_string_attr("service.name", OTLP_JOB),
            otlp_string_attr("service.instance.id", res.service_instance_id),
            otlp_string_attr("k8s.cluster.name", CLUSTER),
            otlp_string_attr("k8s.namespace.name", NAMESPACE),
            otlp_string_attr("k8s.pod.name", res.pod_name),
            otlp_string_attr("k8s.pod.ip", res.pod_ip),
        ];
        if let Some(uid) = res.pod_uid {
            attrs.push(otlp_string_attr("k8s.pod.uid", uid));
        }

        let mut earliest_ns = u64::MAX;
        let mut latest_ns = 0u64;
        let mut metrics_json = Vec::new();

        for metric in res.metrics {
            let mut points_json = Vec::new();
            for point in metric.points {
                earliest_ns = earliest_ns.min(point.time_unix_nano);
                latest_ns = latest_ns.max(point.time_unix_nano);
                points_json.push(json!({
                    "attributes": [otlp_string_attr("obs.case", point.case_id)],
                    "timeUnixNano": point.time_unix_nano.to_string(),
                    "asDouble": point.value,
                }));

                // Real OTLP conversion maps:
                // - metric name via dot->underscore sanitization
                // - service.name -> job, service.instance.id -> instance
                // - data point attribute obs.case -> obs_case
                // - resource k8s.* attributes go to target_info, NOT the metric series
                // - timestamp floors timeUnixNano / 1_000_000 to milliseconds
                let exported_labels = label_map(&[
                    ("__name__", metric.exported_name),
                    ("instance", res.service_instance_id),
                    ("job", OTLP_JOB),
                    ("obs_case", point.case_id),
                ]);
                let converted_ms = (point.time_unix_nano / 1_000_000) as i64;
                let target_ledger = if metric.exported_name == OTLP_METRIC_EXPORTED {
                    &mut expected_active
                } else {
                    &mut expected_unmapped
                };
                let series_points = target_ledger.entry(exported_labels).or_default();
                assert!(
                    series_points
                        .insert(converted_ms, ExportValue::Float(point.value.to_bits()))
                        .is_none(),
                    "duplicate converted OTLP point for {}",
                    point.case_id
                );
            }
            metrics_json.push(json!({
                "name": metric.raw_name,
                "gauge": {"dataPoints": points_json},
            }));
        }

        // All points within each resource span well under 150s, so target_info emits
        // at earliest_ms and latest_ms (deduplicated when equal).
        let mut ti_labels = label_map(&[
            ("__name__", "target_info"),
            ("instance", res.service_instance_id),
            ("job", OTLP_JOB),
            ("k8s_cluster_name", CLUSTER),
            ("k8s_namespace_name", NAMESPACE),
            ("k8s_pod_ip", res.pod_ip),
            ("k8s_pod_name", res.pod_name),
        ]);
        if let Some(uid) = res.pod_uid {
            ti_labels.insert("k8s_pod_uid".to_owned(), uid.to_owned());
        }
        let ti_points = expected_target_info.entry(ti_labels).or_default();
        ti_points.insert(
            (earliest_ns / 1_000_000) as i64,
            ExportValue::Float(1.0_f64.to_bits()),
        );
        ti_points.insert(
            (latest_ns / 1_000_000) as i64,
            ExportValue::Float(1.0_f64.to_bits()),
        );

        resource_metrics.push(json!({
            "resource": {"attributes": attrs},
            "scopeMetrics": [{
                "scope": {"name": "m3-dual-check"},
                "metrics": metrics_json,
            }],
        }));
    }

    let payload = json!({ "resourceMetrics": resource_metrics });
    (
        serde_json::to_vec(&payload).expect("serialize OTLP JSON"),
        expected_active,
        expected_unmapped,
        expected_target_info,
    )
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
        instance: IP_REUSED_ENDPOINT,
        node_uid: NODE_A,
        replica_set_uid: RS_V1,
        deployment_uid: DEPLOY_CHECKOUT,
        phase: Some("Running"),
    };
    let other_attrs = PodAttributes {
        pod: POD_NAME_OTHER,
        instance: IP_OTHER_ENDPOINT,
        node_uid: NODE_X,
        replica_set_uid: RS_WORKER,
        deployment_uid: DEPLOY_WORKER,
        phase: Some("Running"),
    };
    let new_attrs = PodAttributes {
        pod: POD_NAME_REUSED,
        instance: IP_REUSED_ENDPOINT,
        node_uid: NODE_B,
        replica_set_uid: RS_V2,
        deployment_uid: DEPLOY_CHECKOUT,
        phase: Some("Running"),
    };

    let snap0 = TimeRange::inclusive(T_OLD_START - 50, T_OLD_START).unwrap();
    let snap1 = TimeRange::inclusive(T_OLD_END, T_OLD_END + 50).unwrap();
    let snap2 = TimeRange::inclusive(T_NEW_START - 50, T_NEW_START).unwrap();
    let snap3 = TimeRange::inclusive(T_NEW_END, T_NEW_END + 50).unwrap();

    vec![
        PodVersion {
            owner,
            pod_uid: POD_UID_OLD,
            attributes: old_attrs,
            versions,
            snapshot: 0,
            read: snap0,
            valid_until_ms: Some(T_OLD_END),
        },
        PodVersion {
            owner,
            pod_uid: POD_UID_OTHER,
            attributes: other_attrs,
            versions,
            snapshot: 0,
            read: snap0,
            valid_until_ms: Some(T_OLD_END),
        },
        PodVersion {
            owner,
            pod_uid: POD_UID_OLD,
            attributes: old_attrs,
            versions,
            snapshot: 1,
            read: snap1,
            valid_until_ms: None,
        },
        PodVersion {
            owner,
            pod_uid: POD_UID_OTHER,
            attributes: other_attrs,
            versions,
            snapshot: 1,
            read: snap1,
            valid_until_ms: None,
        },
        PodVersion {
            owner,
            pod_uid: POD_UID_NEW,
            attributes: new_attrs,
            versions,
            snapshot: 2,
            read: snap2,
            valid_until_ms: Some(T_NEW_END),
        },
        PodVersion {
            owner,
            pod_uid: POD_UID_NEW,
            attributes: new_attrs,
            versions,
            snapshot: 3,
            read: snap3,
            valid_until_ms: None,
        },
    ]
}

fn expected_placements(
    owner: EntityScope<'static>,
) -> (
    PodPlacement<'static>,
    PodPlacement<'static>,
    PodPlacement<'static>,
) {
    let old = PodPlacement {
        owner,
        deployment_uid: DEPLOY_CHECKOUT,
        replica_set_uid: RS_V1,
        pod_uid: POD_UID_OLD,
        node_uid: NODE_A,
        pod: POD_NAME_REUSED,
        instance: IP_REUSED_ENDPOINT,
        from_ms: T_OLD_START,
        until_ms: Some(T_OLD_END),
    };
    let other = PodPlacement {
        owner,
        deployment_uid: DEPLOY_WORKER,
        replica_set_uid: RS_WORKER,
        pod_uid: POD_UID_OTHER,
        node_uid: NODE_X,
        pod: POD_NAME_OTHER,
        instance: IP_OTHER_ENDPOINT,
        from_ms: T_OLD_START,
        until_ms: Some(T_OLD_END),
    };
    let new = PodPlacement {
        owner,
        deployment_uid: DEPLOY_CHECKOUT,
        replica_set_uid: RS_V2,
        pod_uid: POD_UID_NEW,
        node_uid: NODE_B,
        pod: POD_NAME_REUSED,
        instance: IP_REUSED_ENDPOINT,
        from_ms: T_NEW_START,
        until_ms: Some(T_NEW_END),
    };
    (old, other, new)
}

fn wait_for_leader_and_catalog(nodes: &[Node], label: &str) {
    eventually(label, || {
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
}

fn register_route_with_retry(node: &Node, route: &str) {
    let empty_rw1 = snappy_compress(&[]);
    let path = format!("{route}/api/v1/write");
    let label = format!("register route {route} on node {}", node.id);
    let (status, _, body) = until_served(&label, || {
        send(
            node,
            "POST",
            &path,
            &[
                ("Content-Encoding", "snappy"),
                ("Content-Type", "application/x-protobuf"),
            ],
            &empty_rw1,
        )
    });
    assert_eq!(status, 204, "{label}: {}", String::from_utf8_lossy(&body));
}

fn resolve_scope_id(nodes: &[Node], route_key: &str) -> ScopeId {
    eventually(&format!("scope_id for route {route_key}"), || {
        let mut agreed: Option<u32> = None;
        for node in nodes {
            let (status, _, body) = send(node, "GET", "/api/v1/status/cluster", &[], &[]).ok()?;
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

fn confirm_rw1_write(node: &Node, route: &str, raw_proto: &[u8]) {
    let compressed = snappy_compress(raw_proto);
    let path = format!("{route}/api/v1/write");
    let label = format!("confirm RW1 write {path} via node {}", node.id);
    let (status, _, body) = until_served(&label, || {
        send(
            node,
            "POST",
            &path,
            &[
                ("Content-Encoding", "snappy"),
                ("Content-Type", "application/x-protobuf"),
            ],
            &compressed,
        )
    });
    assert_eq!(status, 204, "{label}: {}", String::from_utf8_lossy(&body));
}

/// Requires an exact full-success OTLP JSON receipt (`HTTP 200`, `application/json`, empty `{}`
/// body with NO `partialSuccess`).
fn confirm_otlp_json_write(node: &Node, route: &str, json_bytes: &[u8]) {
    let path = format!("{route}/api/v1/otlp/v1/metrics");
    let label = format!("confirm OTLP JSON write {path} via node {}", node.id);
    let (status, content_type, body) = until_served(&label, || {
        send(
            node,
            "POST",
            &path,
            &[("Content-Type", "application/json")],
            json_bytes,
        )
    });
    assert_eq!(
        (status, content_type.as_str()),
        (200, "application/json"),
        "{label}: {}",
        String::from_utf8_lossy(&body)
    );
    let reply: Value = serde_json::from_slice(&body).expect("OTLP JSON response");
    assert!(
        reply.get("partialSuccess").is_none() && reply == json!({}),
        "{label}: partialSuccess is not full confirmation: {reply}"
    );
}

fn is_full_otlp_confirmation(status: u16, content_type: &str, body: &[u8]) -> bool {
    if status != 200 || content_type != "application/json" {
        return false;
    }
    serde_json::from_slice::<Value>(body)
        .is_ok_and(|reply| reply.get("partialSuccess").is_none() && reply == json!({}))
}

fn send_otlp_partial_success_unconfirmed(node: &Node, route: &str) {
    let payload = json!({
        "resourceMetrics": [{
            "resource": {"attributes": [
                otlp_string_attr("service.name", OTLP_PARTIAL_JOB),
                otlp_string_attr("service.instance.id", "res-partial"),
                otlp_string_attr("k8s.cluster.name", CLUSTER),
                otlp_string_attr("k8s.namespace.name", NAMESPACE),
                otlp_string_attr("k8s.pod.uid", POD_UID_OLD),
            ]},
            "scopeMetrics": [{
                "scope": {"name": "m3-partial-check"},
                "metrics": [
                    {
                        "name": OTLP_PARTIAL_VALID_RAW,
                        "gauge": {"dataPoints": [{
                            "attributes": [otlp_string_attr("obs.case", "partial_valid")],
                            "timeUnixNano": ms_to_ns(T_PARTIAL_VALID).to_string(),
                            "asDouble": 601.0,
                        }]}
                    },
                    {
                        "name": OTLP_PARTIAL_DELTA_RAW,
                        "sum": {
                            "aggregationTemporality": 1,
                            "isMonotonic": true,
                            "dataPoints": [{
                                "attributes": [otlp_string_attr("obs.case", "partial_rejected_delta")],
                                "timeUnixNano": ms_to_ns(T_PARTIAL_DELTA).to_string(),
                                "asDouble": VAL_PARTIAL_DELTA,
                            }]
                        }
                    }
                ]
            }]
        }]
    });
    let bytes = serde_json::to_vec(&payload).unwrap();
    let path = format!("{route}/api/v1/otlp/v1/metrics");
    let (status, content_type, body) = until_served("OTLP partialSuccess probe", || {
        send(
            node,
            "POST",
            &path,
            &[("Content-Type", "application/json")],
            &bytes,
        )
    });
    assert_eq!((status, content_type.as_str()), (200, "application/json"));
    let reply: Value = serde_json::from_slice(&body).expect("partialSuccess JSON");
    assert_eq!(
        reply["partialSuccess"]["rejectedDataPoints"], "1",
        "expected partialSuccess rejecting delta temporality: {reply}"
    );
    assert!(
        reply["partialSuccess"]["errorMessage"]
            .as_str()
            .unwrap_or_default()
            .contains("delta temporality"),
        "{reply}"
    );
    assert!(
        !is_full_otlp_confirmation(status, &content_type, &body),
        "partialSuccess must never be accepted as full confirmation"
    );
}

fn send_rejected_rw1_and_otlp_writes(node: &Node, route: &str) {
    // 1. RW1 write rejected with HTTP 400 (duplicate pod_uid label).
    let mut bad_rw1 = Vec::new();
    encode_series(
        &mut bad_rw1,
        &[
            ("__name__", PROM_METRIC),
            ("cluster", CLUSTER),
            ("instance", IP_REUSED_ENDPOINT),
            ("namespace", NAMESPACE),
            ("pod_uid", POD_UID_OLD),
            ("pod_uid", POD_UID_OLD),
            ("stream", "old_uid"),
        ],
        &[Sample {
            timestamp: T_UNCONFIRMED_RW1_BAD,
            value: VAL_UNCONFIRMED_RW1_BAD,
        }],
    );
    let (rw_status, _, rw_body) = until_served("rejected duplicate-label RW1", || {
        send(
            node,
            "POST",
            &format!("{route}/api/v1/write"),
            &[
                ("Content-Encoding", "snappy"),
                ("Content-Type", "application/x-protobuf"),
            ],
            &snappy_compress(&bad_rw1),
        )
    });
    assert_eq!(
        rw_status,
        400,
        "duplicate-label RW1 must be rejected with HTTP 400: {}",
        String::from_utf8_lossy(&rw_body)
    );

    // 2. OTLP JSON rejected with HTTP 400 (malformed JSON) and HTTP 415 (unsupported encoding).
    let otlp_path = format!("{route}/api/v1/otlp/v1/metrics");
    let (bad_json_status, bad_json_ct, bad_json_body) = until_served("malformed OTLP JSON", || {
        send(
            node,
            "POST",
            &otlp_path,
            &[("Content-Type", "application/json")],
            b"{\"resourceMetrics\":[",
        )
    });
    assert_eq!(bad_json_status, 400, "{bad_json_body:?}");
    assert!(!is_full_otlp_confirmation(
        bad_json_status,
        &bad_json_ct,
        &bad_json_body
    ));

    let rejected_otlp = serde_json::to_vec(&json!({
        "resourceMetrics": [{
            "resource": {"attributes": [
                otlp_string_attr("service.name", OTLP_JOB),
                otlp_string_attr("service.instance.id", RES_OLD),
                otlp_string_attr("k8s.cluster.name", CLUSTER),
                otlp_string_attr("k8s.namespace.name", NAMESPACE),
                otlp_string_attr("k8s.pod.uid", POD_UID_OLD),
            ]},
            "scopeMetrics": [{
                "metrics": [{
                    "name": OTLP_METRIC_RAW,
                    "gauge": {"dataPoints": [{
                        "attributes": [otlp_string_attr("obs.case", "rejected_encoding")],
                        "timeUnixNano": ms_to_ns(T_UNCONFIRMED_OTLP_BAD).to_string(),
                        "asDouble": VAL_UNCONFIRMED_OTLP_BAD,
                    }]}
                }]
            }]
        }]
    }))
    .unwrap();
    let (enc_status, enc_ct, enc_body) = until_served("unsupported OTLP encoding", || {
        send(
            node,
            "POST",
            &otlp_path,
            &[
                ("Content-Type", "application/json"),
                ("Content-Encoding", "br"),
            ],
            &rejected_otlp,
        )
    });
    assert_eq!(enc_status, 415, "{}", String::from_utf8_lossy(&enc_body));
    assert!(!is_full_otlp_confirmation(enc_status, &enc_ct, &enc_body));
    assert_eq!(enc_ct, "application/json");
    assert_eq!(
        serde_json::from_slice::<Value>(&enc_body).unwrap(),
        json!({
            "code": 3,
            "message": ENCODING_ERROR
        })
    );
}

fn send_unavailable_unconfirmed_writes(node: &Node, route: &str) {
    // Only one node is alive, so RF=2 cannot confirm on two disks: expect 503/504 or timeout.
    let mut rw_raw = Vec::new();
    encode_series(
        &mut rw_raw,
        &[
            ("__name__", PROM_METRIC),
            ("cluster", CLUSTER),
            ("instance", IP_REUSED_ENDPOINT),
            ("namespace", NAMESPACE),
            ("pod_uid", POD_UID_OLD),
            ("stream", "old_uid"),
        ],
        &[Sample {
            timestamp: T_UNCONFIRMED_RW1_UNAVAIL,
            value: VAL_UNCONFIRMED_RW1_UNAVAIL,
        }],
    );
    let rw_reply = send(
        node,
        "POST",
        &format!("{route}/api/v1/write"),
        &[
            ("Content-Encoding", "snappy"),
            ("Content-Type", "application/x-protobuf"),
        ],
        &snappy_compress(&rw_raw),
    );
    if let Ok((status, _, body)) = rw_reply {
        assert!(
            matches!(status, 503 | 504),
            "lone survivor must refuse RF=2 RW1 write, got HTTP {status}: {}",
            String::from_utf8_lossy(&body)
        );
    }

    let otlp_unavail = serde_json::to_vec(&json!({
        "resourceMetrics": [{
            "resource": {"attributes": [
                otlp_string_attr("service.name", OTLP_JOB),
                otlp_string_attr("service.instance.id", RES_OLD),
                otlp_string_attr("k8s.cluster.name", CLUSTER),
                otlp_string_attr("k8s.namespace.name", NAMESPACE),
                otlp_string_attr("k8s.pod.uid", POD_UID_OLD),
            ]},
            "scopeMetrics": [{
                "metrics": [{
                    "name": OTLP_METRIC_RAW,
                    "gauge": {"dataPoints": [{
                        "attributes": [otlp_string_attr("obs.case", "unconfirmed_unavail")],
                        "timeUnixNano": ms_to_ns(T_UNCONFIRMED_OTLP_UNAVAIL).to_string(),
                        "asDouble": VAL_UNCONFIRMED_OTLP_UNAVAIL,
                    }]}
                }]
            }]
        }]
    }))
    .unwrap();
    let otlp_reply = send(
        node,
        "POST",
        &format!("{route}/api/v1/otlp/v1/metrics"),
        &[("Content-Type", "application/json")],
        &otlp_unavail,
    );
    if let Ok((status, ct, body)) = otlp_reply {
        assert!(
            !is_full_otlp_confirmation(status, &ct, &body) && matches!(status, 503 | 504),
            "lone survivor must refuse RF=2 OTLP write, got HTTP {status}: {}",
            String::from_utf8_lossy(&body)
        );
    }
}

fn export_raw_series(node: &Node, route: &str, selector: &str) -> SeriesLedger {
    let query = form_urlencoded::Serializer::new(String::new())
        .append_pair("match[]", selector)
        .finish();
    let path = format!("{route}/api/v1/export?{query}");
    let label = format!("export {selector} on {route} via node {}", node.id);
    let (status, _, body) = until_served(&label, || send(node, "GET", &path, &[], &[]));
    assert_eq!(status, 200, "{label}: {}", String::from_utf8_lossy(&body));
    let text = String::from_utf8(body).expect("export UTF-8");
    let mut exported = SeriesLedger::new();
    for line in text.lines() {
        if line.is_empty() {
            continue;
        }
        let row: Value = serde_json::from_str(line).expect("export JSONL row");
        let metric_obj = row["metric"].as_object().expect("metric object");
        let mut labels = LabelMap::new();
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
            "{label}: timestamps/values length mismatch: {line}"
        );
        let mut points = BTreeMap::new();
        let mut prev_ts: Option<i64> = None;
        for (ts_v, val_v) in timestamps.iter().zip(values.iter()) {
            let ts = ts_v.as_i64().expect("raw millisecond i64 timestamp");
            if let Some(prev) = prev_ts {
                assert!(
                    ts > prev,
                    "{label}: export timestamps not strictly ascending: prev={prev} cur={ts}"
                );
            }
            prev_ts = Some(ts);
            let value = if val_v.is_null() {
                ExportValue::Null
            } else {
                ExportValue::Float(val_v.as_f64().expect("finite float value").to_bits())
            };
            assert!(
                points.insert(ts, value).is_none(),
                "{label}: duplicate timestamp {ts}"
            );
        }
        assert!(
            exported.insert(labels, points).is_none(),
            "{label}: duplicate exported series: {line}"
        );
    }
    exported
}

fn assert_ledger_matches(stage: &str, name: &str, actual: &SeriesLedger, expected: &SeriesLedger) {
    assert_eq!(
        actual, expected,
        "{stage} {name}: raw /api/v1/export mismatch"
    );
}

fn assert_unconfirmed_absent(stage: &str, exported: &SeriesLedger, forbidden: &[(i64, f64)]) {
    for &(ts, val) in forbidden {
        let bits = ExportValue::Float(val.to_bits());
        for (labels, points) in exported {
            assert_ne!(
                points.get(&ts),
                Some(&bits),
                "{stage}: unconfirmed sample (ts={ts}, val={val}) leaked into {labels:?}"
            );
        }
    }
}

/// Builds a client-side `ReplicaSeriesDirectory` view exclusively from the canonical labels
/// returned by real `/api/v1/export`. Client-generated `SeriesId`, `TabletId`, and
/// `ReadWatermark` are local view coordinates only and are never treated as server values.
fn build_client_export_directory_view(
    scope: ScopeId,
    exported_rw1: &SeriesLedger,
) -> ReplicaSeriesDirectory {
    let mut directory =
        ReplicaSeriesDirectory::new(CLIENT_VIEW_TABLET_ID, SlotRange::new(0, 127).unwrap());
    for (idx, labels) in exported_rw1.keys().enumerate() {
        let mut canonical: Vec<CanonicalLabel> = labels
            .iter()
            .map(|(k, v)| CanonicalLabel::new(k.as_str(), v.as_str()).unwrap())
            .collect();
        canonical.sort_unstable();
        let series_id = SeriesId::encode(SlotId(1), (idx + 1) as u64).unwrap();
        let origin = OriginSeq::new(
            CLIENT_VIEW_WATERMARK.epoch,
            CLIENT_VIEW_WATERMARK.committed_seq,
            idx as u32,
        );
        directory
            .apply_series_def(SeriesDef::new(scope, series_id, canonical, origin).unwrap())
            .unwrap();
    }
    directory
}

fn snapshot_report(report: &Report<'_>) -> AttributionSnapshot {
    let prometheus = report
        .prometheus
        .iter()
        .map(|row| OwnedPromRow {
            series_index: row.series_index,
            source: row.point.source,
            timestamp_ms: row.point.timestamp_ms,
            registered_metric: row.registered_metric,
            placement: row.point.placement.map(|(evidence, p)| {
                (
                    evidence,
                    p.pod_uid.to_owned(),
                    p.node_uid.to_owned(),
                    p.instance.to_owned(),
                )
            }),
            pair: row.pair,
        })
        .collect();
    let otlp = report
        .otlp
        .iter()
        .map(|row| OwnedOtlpRow {
            resource_index: row.point.resource_index,
            scope_index: row.point.scope_index,
            metric_index: row.point.metric_index,
            point_index: row.point.point_index,
            time_unix_nano: row.point.time_unix_nano,
            registered_metric: row.registered_metric,
            placement: row.point.placement.map(|p| {
                (
                    p.pod_uid.to_owned(),
                    p.node_uid.to_owned(),
                    p.instance.to_owned(),
                )
            }),
            pair: row.pair,
        })
        .collect();
    AttributionSnapshot {
        scope: report.owner.scope,
        prometheus,
        otlp,
    }
}

fn verify_attribution_replay(
    stage: &str,
    owner_a: EntityScope<'static>,
    owner_b: EntityScope<'static>,
    exported_rw1: &SeriesLedger,
    inputs: ConfirmedInputs<'_>,
) -> AttributionSnapshot {
    let client_directory = build_client_export_directory_view(owner_a.scope, exported_rw1);
    let versions = authorized_pod_versions(owner_a);
    let settled_history = MetricHistory::build(owner_a, &versions, ENTITY_BUDGET).unwrap();

    // Preferred explicit-UID-only binding: zero Pod-name or direct-endpoint alias fallback.
    let explicit_uid_binding = PromBinding {
        owner: owner_a,
        metric: PROM_METRIC,
        cluster_label: "cluster",
        namespace_label: "namespace",
        pod_uid_labels: &["pod_uid"],
        pod_name_label: None,
        direct_endpoint_label: None,
    };

    let prom_auth = Authorized {
        owner: owner_a,
        input: inputs.raw_rw1,
    };
    let otlp_auth = Authorized {
        owner: owner_a,
        input: OtlpInput::Json(inputs.raw_otlp_json),
    };

    // 1. Default-off guarantee: an unregistered resolver refuses comparison.
    assert_eq!(
        MetricResolver::default().compare(
            prom_auth,
            otlp_auth,
            inputs.declarations,
            COMPARE_LIMITS
        ),
        Err(CompareError::Disabled),
        "{stage}: MetricResolver must be disabled by default"
    );

    // 2. Cross-tenant registration and call rejection.
    assert_eq!(
        MetricResolver::register(
            &settled_history,
            PromBinding {
                owner: owner_b,
                ..explicit_uid_binding
            },
            OTLP_METRIC_RAW,
            &client_directory,
            CLIENT_VIEW_WATERMARK,
            ENTITY_BUDGET,
        )
        .err(),
        Some(EntityError::ScopeMismatch),
        "{stage}: cross-tenant MetricResolver::register must fail"
    );

    let resolver = MetricResolver::register(
        &settled_history,
        explicit_uid_binding,
        OTLP_METRIC_RAW,
        &client_directory,
        CLIENT_VIEW_WATERMARK,
        ENTITY_BUDGET,
    )
    .unwrap();

    for (bad_prom, bad_otlp) in [
        (
            Authorized {
                owner: owner_b,
                input: inputs.raw_rw1,
            },
            otlp_auth,
        ),
        (
            prom_auth,
            Authorized {
                owner: owner_b,
                input: OtlpInput::Json(inputs.raw_otlp_json),
            },
        ),
    ] {
        assert_eq!(
            resolver.compare(bad_prom, bad_otlp, inputs.declarations, COMPARE_LIMITS),
            Err(CompareError::Entity(EntityError::ScopeMismatch)),
            "{stage}: cross-tenant compare must fail"
        );
    }

    // 3. No automatic cross-source merging: empty declarations keep every row unpaired while
    //    preserving each protocol's independent resolution.
    let unpaired = resolver
        .compare(prom_auth, otlp_auth, &[], COMPARE_LIMITS)
        .unwrap();
    assert_eq!(unpaired.prometheus.len(), 12, "{stage}");
    assert_eq!(unpaired.otlp.len(), 12, "{stage}");
    assert!(
        unpaired.prometheus.iter().all(|row| row.pair.is_none()),
        "{stage}: undeclared RW1 rows must never auto-pair"
    );
    assert!(
        unpaired.otlp.iter().all(|row| row.pair.is_none()),
        "{stage}: undeclared OTLP rows must never auto-pair"
    );

    // 4. Replay before any right-witnessed interval exists: confirmed writes remain unresolved
    //    (zero SamePod matches), while time-precision and unmapped-metric distinctions hold.
    let mut early_row = versions[0];
    early_row.valid_until_ms = None;
    let early_history = MetricHistory::build(owner_a, &[early_row], ENTITY_BUDGET).unwrap();
    let early_resolver = MetricResolver::register(
        &early_history,
        explicit_uid_binding,
        OTLP_METRIC_RAW,
        &client_directory,
        CLIENT_VIEW_WATERMARK,
        ENTITY_BUDGET,
    )
    .unwrap();
    let early_report = early_resolver
        .compare(prom_auth, otlp_auth, inputs.declarations, COMPARE_LIMITS)
        .unwrap();
    let early_outcomes: Vec<Outcome> = inputs
        .declarations
        .iter()
        .enumerate()
        .map(|(decl_idx, _)| {
            early_report
                .prometheus
                .iter()
                .find_map(|r| {
                    r.pair
                        .filter(|p| p.declaration_index == decl_idx)
                        .map(|p| p.outcome)
                })
                .unwrap()
        })
        .collect();
    assert_eq!(
        early_outcomes,
        [
            Outcome::NeitherResolved,
            Outcome::NeitherResolved,
            Outcome::Submillisecond,
            Outcome::DifferentTime,
            Outcome::NeitherResolved,
            Outcome::UnmappedMetric,
            Outcome::NeitherResolved,
            Outcome::NeitherResolved,
            Outcome::NeitherResolved,
            Outcome::NeitherResolved,
        ],
        "{stage}: unwitnessed history must never produce SamePod"
    );

    // 5. Full replay on settled authorized PodVersion history.
    let report = resolver
        .compare(prom_auth, otlp_auth, inputs.declarations, COMPARE_LIMITS)
        .unwrap();
    assert_eq!(report.owner, owner_a, "{stage}");
    assert_eq!(
        (report.prometheus.len(), report.otlp.len()),
        (12, 12),
        "{stage}"
    );

    // Independent per-point evidence must be identical with or without declarations.
    for (paired_row, unpaired_row) in report.prometheus.iter().zip(&unpaired.prometheus) {
        assert_eq!(
            paired_row.series_index, unpaired_row.series_index,
            "{stage}"
        );
        assert_eq!(paired_row.point, unpaired_row.point, "{stage}");
        assert_eq!(
            paired_row.registered_metric, unpaired_row.registered_metric,
            "{stage}"
        );
    }
    for (paired_row, unpaired_row) in report.otlp.iter().zip(&unpaired.otlp) {
        assert_eq!(paired_row.point, unpaired_row.point, "{stage}");
        assert_eq!(
            paired_row.registered_metric, unpaired_row.registered_metric,
            "{stage}"
        );
    }

    let (old_pod, other_pod, new_pod) = expected_placements(owner_a);

    // Check every RW1 point's independent resolution and coordinate.
    let expected_prom = [
        (
            0,
            Source::Sample(0),
            T_SAME_POD_OLD,
            Ok((Evidence::PodUid, old_pod)),
        ),
        (
            0,
            Source::Sample(1),
            T_UID_CONFLICT_OTHER,
            Ok((Evidence::PodUid, old_pod)),
        ),
        (
            0,
            Source::Sample(2),
            T_SUBMS_OLD_MS,
            Ok((Evidence::PodUid, old_pod)),
        ),
        (
            0,
            Source::Sample(3),
            T_DIFF_TIME_PROM,
            Ok((Evidence::PodUid, old_pod)),
        ),
        (
            0,
            Source::Sample(4),
            T_UNDECLARED_SAME_POD,
            Ok((Evidence::PodUid, old_pod)),
        ),
        (
            0,
            Source::Sample(5),
            T_RW1_ONLY_UNPAIRED,
            Ok((Evidence::PodUid, old_pod)),
        ),
        (
            0,
            Source::Sample(6),
            T_OTLP_MISSING_UID,
            Ok((Evidence::PodUid, old_pod)),
        ),
        (
            0,
            Source::Sample(7),
            T_UNMAPPED_METRIC,
            Ok((Evidence::PodUid, old_pod)),
        ),
        (
            0,
            Source::Sample(8),
            T_GAP_BOTH,
            Err(prom::Unresolved::HistoryGap),
        ),
        (
            1,
            Source::Sample(0),
            T_SAME_POD_NEW_REUSED_IP,
            Ok((Evidence::PodUid, new_pod)),
        ),
        (
            1,
            Source::Sample(1),
            T_UID_CONFLICT_REUSED_IP,
            Ok((Evidence::PodUid, new_pod)),
        ),
        (
            2,
            Source::Sample(0),
            T_REUSED_IP_NO_UID,
            Err(prom::Unresolved::NoTrustedIdentity),
        ),
    ];
    for (idx, &(series_index, source, ts, placement)) in expected_prom.iter().enumerate() {
        let row = report.prometheus[idx];
        assert_eq!(row.series_index, series_index, "{stage} prom[{idx}]");
        assert!(row.registered_metric, "{stage} prom[{idx}]");
        assert_eq!(row.point.source, source, "{stage} prom[{idx}]");
        assert_eq!(row.point.timestamp_ms, ts, "{stage} prom[{idx}]");
        assert_eq!(row.point.placement, placement, "{stage} prom[{idx}]");
    }

    // Check every OTLP point's independent resolution, original nanosecond time, and mapping flag.
    let expected_otlp = [
        ExpectedOtlpRow {
            resource_index: 0,
            metric_index: 0,
            point_index: 0,
            time_unix_nano: ms_to_ns(T_SAME_POD_OLD),
            registered_metric: true,
            placement: Ok(&old_pod),
        },
        ExpectedOtlpRow {
            resource_index: 0,
            metric_index: 0,
            point_index: 1,
            time_unix_nano: ms_to_ns(T_SUBMS_OLD_MS) + SUBMS_OFFSET_NS,
            registered_metric: true,
            placement: Ok(&old_pod),
        },
        ExpectedOtlpRow {
            resource_index: 0,
            metric_index: 0,
            point_index: 2,
            time_unix_nano: ms_to_ns(T_DIFF_TIME_OTLP),
            registered_metric: true,
            placement: Ok(&old_pod),
        },
        ExpectedOtlpRow {
            resource_index: 0,
            metric_index: 0,
            point_index: 3,
            time_unix_nano: ms_to_ns(T_UNDECLARED_SAME_POD),
            registered_metric: true,
            placement: Ok(&old_pod),
        },
        ExpectedOtlpRow {
            resource_index: 0,
            metric_index: 0,
            point_index: 4,
            time_unix_nano: ms_to_ns(T_OTLP_ONLY_UNPAIRED),
            registered_metric: true,
            placement: Ok(&old_pod),
        },
        ExpectedOtlpRow {
            resource_index: 0,
            metric_index: 0,
            point_index: 5,
            time_unix_nano: ms_to_ns(T_GAP_BOTH),
            registered_metric: true,
            placement: Err(otlp::Unresolved::HistoryGap),
        },
        ExpectedOtlpRow {
            resource_index: 0,
            metric_index: 1,
            point_index: 0,
            time_unix_nano: ms_to_ns(T_UNMAPPED_METRIC),
            registered_metric: false,
            placement: Ok(&old_pod),
        },
        ExpectedOtlpRow {
            resource_index: 1,
            metric_index: 0,
            point_index: 0,
            time_unix_nano: ms_to_ns(T_UID_CONFLICT_OTHER),
            registered_metric: true,
            placement: Ok(&other_pod),
        },
        ExpectedOtlpRow {
            resource_index: 2,
            metric_index: 0,
            point_index: 0,
            time_unix_nano: ms_to_ns(T_OTLP_MISSING_UID),
            registered_metric: true,
            placement: Err(otlp::Unresolved::MissingPodUid),
        },
        ExpectedOtlpRow {
            resource_index: 3,
            metric_index: 0,
            point_index: 0,
            time_unix_nano: ms_to_ns(T_SAME_POD_NEW_REUSED_IP),
            registered_metric: true,
            placement: Ok(&new_pod),
        },
        ExpectedOtlpRow {
            resource_index: 3,
            metric_index: 0,
            point_index: 1,
            time_unix_nano: ms_to_ns(T_REUSED_IP_NO_UID),
            registered_metric: true,
            placement: Ok(&new_pod),
        },
        ExpectedOtlpRow {
            resource_index: 4,
            metric_index: 0,
            point_index: 0,
            time_unix_nano: ms_to_ns(T_UID_CONFLICT_REUSED_IP),
            registered_metric: true,
            placement: Err(otlp::Unresolved::PodUidConflict),
        },
    ];
    for (idx, exp) in expected_otlp.iter().enumerate() {
        let row = report.otlp[idx];
        assert_eq!(
            row.point.resource_index, exp.resource_index,
            "{stage} otlp[{idx}]"
        );
        assert_eq!(row.point.scope_index, 0, "{stage} otlp[{idx}]");
        assert_eq!(
            row.point.metric_index, exp.metric_index,
            "{stage} otlp[{idx}]"
        );
        assert_eq!(
            row.point.point_index, exp.point_index,
            "{stage} otlp[{idx}]"
        );
        assert_eq!(
            row.point.time_unix_nano, exp.time_unix_nano,
            "{stage} otlp[{idx}]"
        );
        assert_eq!(
            row.registered_metric, exp.registered_metric,
            "{stage} otlp[{idx}]"
        );
        assert_eq!(row.point.placement, exp.placement, "{stage} otlp[{idx}]");
    }

    // Check all 10 declared pairs bidirectionally and preserve exact declaration coordinates.
    let expected_pairs = [
        (0usize, 0usize, Outcome::SamePod),
        (1, 7, Outcome::UidConflict),
        (2, 1, Outcome::Submillisecond),
        (3, 2, Outcome::DifferentTime),
        (6, 8, Outcome::PrometheusOnly),
        (7, 6, Outcome::UnmappedMetric),
        (8, 5, Outcome::NeitherResolved),
        (9, 9, Outcome::SamePod),
        (10, 11, Outcome::UidConflict),
        (11, 10, Outcome::OtlpOnly),
    ];
    for (decl_idx, &(pi, oi, outcome)) in expected_pairs.iter().enumerate() {
        let prom_row = report.prometheus[pi];
        let otlp_row = report.otlp[oi];
        assert_eq!(
            prom_row.pair,
            Some(PairCheck {
                declaration_index: decl_idx,
                peer_index: oi,
                outcome,
            }),
            "{stage} decl[{decl_idx}] prom[{pi}]"
        );
        assert_eq!(
            otlp_row.pair,
            Some(PairCheck {
                declaration_index: decl_idx,
                peer_index: pi,
                outcome,
            }),
            "{stage} decl[{decl_idx}] otlp[{oi}]"
        );
        assert_eq!(
            inputs.declarations[decl_idx],
            DeclaredPair {
                series_index: prom_row.series_index,
                source: prom_row.point.source,
                resource_index: otlp_row.point.resource_index,
                scope_index: otlp_row.point.scope_index,
                metric_index: otlp_row.point.metric_index,
                point_index: otlp_row.point.point_index,
            },
            "{stage} decl[{decl_idx}] coordinate fidelity"
        );
    }

    // Check undeclared rows stay unpaired (same-Pod/same-ms/same-value 555.0 + one-sided points).
    assert_eq!(
        report.prometheus[4].pair, None,
        "{stage}: undeclared same-Pod RW1"
    );
    assert_eq!(
        report.otlp[3].pair, None,
        "{stage}: undeclared same-Pod OTLP"
    );
    assert_eq!(
        report.prometheus[5].pair, None,
        "{stage}: RW1-only unpaired"
    );
    assert_eq!(report.otlp[4].pair, None, "{stage}: OTLP-only unpaired");

    snapshot_report(&report)
}

#[test]
fn tablet_product_otlp_and_rw1_metric_resolution_survives_restart() {
    let temp = tempfile::tempdir().unwrap();
    let (mut nodes, _tls, config) =
        start_nodes(temp.path(), json!({"cluster": "m3-otlp-metric-resolution"}));
    wait_for_ready_ingresses(&nodes);
    wait_for_leader_and_catalog(&nodes, "initial three-node RF=2 cluster ready");

    // Verify RF=2 three-member cluster via product status endpoint.
    let (status_code, _, status_body) = until_served("cluster status", || {
        send(&nodes[0], "GET", "/api/v1/status/cluster", &[], &[])
    });
    assert_eq!(status_code, 200);
    let cluster_status: Value = serde_json::from_slice(&status_body).unwrap();
    assert_eq!(cluster_status["data"]["replication_factor"], 2);
    assert_eq!(cluster_status["data"]["raft"]["members"], json!([1, 2, 3]));

    // Register isolated Tenant A and Tenant B routes and resolve their server ScopeIds.
    register_route_with_retry(&nodes[0], TENANT_A_ROUTE);
    register_route_with_retry(&nodes[1], TENANT_B_ROUTE);
    let scope_a = resolve_scope_id(&nodes, TENANT_A_KEY);
    let scope_b = resolve_scope_id(&nodes, TENANT_B_KEY);
    assert_ne!(scope_a, scope_b);
    assert!(!scope_a.is_reserved() && !scope_b.is_reserved());

    // Offline attribution is NOT a server-side native entity query endpoint.
    for path in [
        format!("{TENANT_A_ROUTE}/api/v1/entity/history"),
        format!("{TENANT_A_ROUTE}/api/v1/entity/resolve"),
    ] {
        let (code, _, _) = send(&nodes[0], "GET", &path, &[], &[]).unwrap();
        assert_eq!(code, 404, "native entity endpoint must be absent: {path}");
    }

    // Prepare immutable original requests and pre-declared coordinate pairs BEFORE writing.
    let (raw_rw1, expected_rw1) = build_confirmed_rw1_payload();
    let (raw_otlp_json, expected_otlp_active, expected_otlp_unmapped, expected_target_info) =
        build_confirmed_otlp_payload();
    let declarations = predeclared_pairs();

    // Confirm Tenant A RW1 (HTTP 204) and OTLP JSON (HTTP 200, empty {}, no partialSuccess)
    // through distinct cluster ingresses.
    confirm_rw1_write(&nodes[0], TENANT_A_ROUTE, &raw_rw1);
    confirm_otlp_json_write(&nodes[1], TENANT_A_ROUTE, &raw_otlp_json);

    // Write decoy series with matching Pod labels to Tenant B to verify strict tenant isolation.
    let mut tenant_b_rw1 = Vec::new();
    encode_series(
        &mut tenant_b_rw1,
        &[
            ("__name__", PROM_METRIC),
            ("cluster", CLUSTER),
            ("instance", IP_REUSED_ENDPOINT),
            ("namespace", NAMESPACE),
            ("pod_uid", POD_UID_OLD),
            ("stream", "old_uid"),
        ],
        &[Sample {
            timestamp: T_SAME_POD_OLD,
            value: VAL_TENANT_B_RW1,
        }],
    );
    confirm_rw1_write(&nodes[2], TENANT_B_ROUTE, &tenant_b_rw1);
    let tenant_b_otlp = serde_json::to_vec(&json!({
        "resourceMetrics": [{
            "resource": {"attributes": [
                otlp_string_attr("service.name", OTLP_JOB),
                otlp_string_attr("service.instance.id", RES_OLD),
                otlp_string_attr("k8s.cluster.name", CLUSTER),
                otlp_string_attr("k8s.namespace.name", NAMESPACE),
                otlp_string_attr("k8s.pod.uid", POD_UID_OLD),
            ]},
            "scopeMetrics": [{
                "metrics": [{
                    "name": OTLP_METRIC_RAW,
                    "gauge": {"dataPoints": [{
                        "attributes": [otlp_string_attr("obs.case", "same_pod_old")],
                        "timeUnixNano": ms_to_ns(T_SAME_POD_OLD).to_string(),
                        "asDouble": VAL_TENANT_B_OTLP,
                    }]}
                }]
            }]
        }]
    }))
    .unwrap();
    confirm_otlp_json_write(&nodes[2], TENANT_B_ROUTE, &tenant_b_otlp);

    // Negative write confirmations (never added to the confirmed attribution corpus):
    // OTLP partialSuccess, RW1 HTTP 400 duplicate label, OTLP HTTP 400 malformed JSON and HTTP 415.
    send_otlp_partial_success_unconfirmed(&nodes[2], TENANT_A_ROUTE);
    send_rejected_rw1_and_otlp_writes(&nodes[0], TENANT_A_ROUTE);

    let forbidden_samples = [
        (T_PARTIAL_DELTA, VAL_PARTIAL_DELTA),
        (T_UNCONFIRMED_RW1_BAD, VAL_UNCONFIRMED_RW1_BAD),
        (T_UNCONFIRMED_OTLP_BAD, VAL_UNCONFIRMED_OTLP_BAD),
        (T_UNCONFIRMED_RW1_UNAVAIL, VAL_UNCONFIRMED_RW1_UNAVAIL),
        (T_UNCONFIRMED_OTLP_UNAVAIL, VAL_UNCONFIRMED_OTLP_UNAVAIL),
        (T_UNCONFIRMED_DOWN, VAL_UNCONFIRMED_DOWN),
        (T_SAME_POD_OLD, VAL_TENANT_B_RW1),
        (T_SAME_POD_OLD, VAL_TENANT_B_OTLP),
    ];

    let check_all_exports = |stage: &str, nodes: &[Node]| -> SeriesLedger {
        let mut ref_rw1: Option<SeriesLedger> = None;
        for node in nodes {
            let rw1_exp = export_raw_series(node, TENANT_A_ROUTE, PROM_METRIC);
            let otlp_active_exp = export_raw_series(node, TENANT_A_ROUTE, OTLP_METRIC_EXPORTED);
            let otlp_unmapped_exp = export_raw_series(node, TENANT_A_ROUTE, OTLP_UNMAPPED_EXPORTED);
            let otlp_delta_total_exp =
                export_raw_series(node, TENANT_A_ROUTE, OTLP_PARTIAL_DELTA_EXPORTED);
            let otlp_delta_raw_exp =
                export_raw_series(node, TENANT_A_ROUTE, "checkout_otlp_partial_delta");
            let target_info_exp = export_raw_series(
                node,
                TENANT_A_ROUTE,
                &format!(r#"target_info{{job="{OTLP_JOB}"}}"#),
            );

            assert_ledger_matches(stage, PROM_METRIC, &rw1_exp, &expected_rw1);
            assert_ledger_matches(
                stage,
                OTLP_METRIC_EXPORTED,
                &otlp_active_exp,
                &expected_otlp_active,
            );
            assert_ledger_matches(
                stage,
                OTLP_UNMAPPED_EXPORTED,
                &otlp_unmapped_exp,
                &expected_otlp_unmapped,
            );
            assert_ledger_matches(
                stage,
                "target_info",
                &target_info_exp,
                &expected_target_info,
            );
            assert!(
                otlp_delta_total_exp.is_empty() && otlp_delta_raw_exp.is_empty(),
                "{stage}: rejected partialSuccess delta metric must never export on node {}",
                node.id
            );

            // Prove converted OTLP submillisecond point landed on the exact same exported ms
            // as RW1 while MetricResolver still distinguishes them via original timeUnixNano.
            let subms_otlp_labels = label_map(&[
                ("__name__", OTLP_METRIC_EXPORTED),
                ("instance", RES_OLD),
                ("job", OTLP_JOB),
                ("obs_case", "subms_old"),
            ]);
            assert_eq!(
                otlp_active_exp[&subms_otlp_labels].get(&T_SUBMS_OLD_MS),
                Some(&ExportValue::Float(203.0_f64.to_bits())),
                "{stage}: converted OTLP subms point must export at floored millisecond"
            );

            assert_unconfirmed_absent(stage, &rw1_exp, &forbidden_samples);
            assert_unconfirmed_absent(stage, &otlp_active_exp, &forbidden_samples);
            assert_unconfirmed_absent(stage, &otlp_unmapped_exp, &forbidden_samples);

            // Tenant B retains its own isolated RW1 and OTLP series with exact values.
            let b_rw1 = export_raw_series(node, TENANT_B_ROUTE, PROM_METRIC);
            let b_otlp = export_raw_series(node, TENANT_B_ROUTE, OTLP_METRIC_EXPORTED);
            assert_eq!(b_rw1.len(), 1, "{stage}: tenant B RW1 series count");
            assert_eq!(b_otlp.len(), 1, "{stage}: tenant B OTLP series count");
            assert_eq!(
                b_rw1.values().next().unwrap().get(&T_SAME_POD_OLD),
                Some(&ExportValue::Float(VAL_TENANT_B_RW1.to_bits())),
                "{stage}: tenant B RW1 value"
            );
            assert_eq!(
                b_otlp.values().next().unwrap().get(&T_SAME_POD_OLD),
                Some(&ExportValue::Float(VAL_TENANT_B_OTLP.to_bits())),
                "{stage}: tenant B OTLP value"
            );

            if let Some(prev) = &ref_rw1 {
                assert_eq!(&rw1_exp, prev, "{stage}: node {} RW1 export drift", node.id);
            } else {
                ref_rw1 = Some(rw1_exp);
            }
        }
        ref_rw1.unwrap()
    };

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

    let confirmed_inputs = ConfirmedInputs {
        raw_rw1: &raw_rw1,
        raw_otlp_json: &raw_otlp_json,
        declarations: &declarations,
    };

    // Pre-restart raw export parity and offline MetricResolver attribution replay.
    let pre_rw1_export = check_all_exports("pre-restart", &nodes);
    let pre_snapshot = verify_attribution_replay(
        "pre-restart",
        owner_a,
        owner_b,
        &pre_rw1_export,
        confirmed_inputs,
    );

    // Begin full same-disk restart: first stop two nodes to prove RF=2 unavailable writes fail
    // unconfirmed (503/504 or timeout), then stop the third node and prove stopped-node writes fail.
    nodes[1].kill();
    nodes[2].kill();
    send_unavailable_unconfirmed_writes(&nodes[0], TENANT_A_ROUTE);
    nodes[0].kill();

    let mut down_rw1 = Vec::new();
    encode_series(
        &mut down_rw1,
        &[
            ("__name__", PROM_METRIC),
            ("cluster", CLUSTER),
            ("instance", IP_REUSED_ENDPOINT),
            ("namespace", NAMESPACE),
            ("pod_uid", POD_UID_OLD),
            ("stream", "old_uid"),
        ],
        &[Sample {
            timestamp: T_UNCONFIRMED_DOWN,
            value: VAL_UNCONFIRMED_DOWN,
        }],
    );
    assert!(
        send(
            &nodes[0],
            "POST",
            &format!("{TENANT_A_ROUTE}/api/v1/write"),
            &[
                ("Content-Encoding", "snappy"),
                ("Content-Type", "application/x-protobuf"),
            ],
            &snappy_compress(&down_rw1),
        )
        .is_err(),
        "write to stopped node must fail unconfirmed"
    );

    // Restart all three processes on their preserved disks.
    for node in &mut nodes {
        node.start(&config, false);
    }
    wait_for_ready_ingresses(&nodes);
    wait_for_leader_and_catalog(&nodes, "post-restart three-node RF=2 cluster ready");
    wait_for_dual_coverage(&nodes[0], "post-restart dual coverage across all tablets");

    // Post-restart raw export parity across all three nodes and identical MetricResolver replay.
    let post_rw1_export = check_all_exports("post-restart", &nodes);
    assert_eq!(
        post_rw1_export, pre_rw1_export,
        "RW1 raw export changed across same-disk restart"
    );

    let post_snapshot = verify_attribution_replay(
        "post-restart",
        owner_a,
        owner_b,
        &post_rw1_export,
        confirmed_inputs,
    );
    assert_eq!(
        post_snapshot, pre_snapshot,
        "MetricResolver attribution changed across same-disk restart"
    );
}
