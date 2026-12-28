// SPDX-License-Identifier: Apache-2.0
//! M3 paired Remote Write 2.0 + OTLP metric attribution check sharing `rw2.rs`'s single
//! three-process RF=2 cluster, tenants, confirmed RW2 request, and same-disk restart (item 232;
//! `HOURWING-PLAN.md` §2.1 and §6 2026-12-26 exception).
//!
//! Scope and boundaries:
//! - Reuses `rw2.rs`'s exact 9-point confirmed RW2 request (`raw_rw2`) and single same-disk
//!   restart without creating a second cluster or weakening any existing RW2 assertion.
//! - Uses distinct, recognizable OTLP metric names (`checkout.rw2.paired.*`) and original
//!   uncompressed JSON bytes confirmed via real `POST /api/v1/otlp/v1/metrics` (`HTTP 200`,
//!   `application/json`, empty `{}` with NO `partialSuccess`), then independently verified via
//!   raw `/api/v1/export` across all three nodes before and after restart.
//! - Keeps write confirmation strictly separate from raw wire decoding: `partialSuccess`, HTTP
//!   400/415 rejections, HTTP 503/504 quorum failures, and stopped-node transport failures are
//!   never admitted into the confirmed ledger or `MetricResolver::compare_rw2` confirmed corpus.
//! - Client-side offline `MetricResolver::compare_rw2` only (no server-side entity endpoint):
//!   builds its local `ReplicaSeriesDirectory` view exclusively from real `/api/v1/export`
//!   canonical labels filtered to `RW2_METRIC`, requires explicit `DeclaredPair` coordinates (no
//!   same-millisecond auto-merging), preserves exact `time_unix_nano` submillisecond differences
//!   and verbatim RW2 `start_timestamp_ms` (including unset `0` and cross-generation old starts),
//!   and rejects unconfirmed malformed inputs and cross-tenant pairing.

use super::*;
use hourwing_tablet_contract::entity_resolution::Rw2Report;

const PAIRED_OTLP_METRIC_RAW: &str = "checkout.rw2.paired.requests";
const PAIRED_OTLP_METRIC_EXPORTED: &str = "checkout_rw2_paired_requests";
const PAIRED_OTLP_UNMAPPED_RAW: &str = "checkout.rw2.paired.unmapped";
const PAIRED_OTLP_UNMAPPED_EXPORTED: &str = "checkout_rw2_paired_unmapped";
const PAIRED_OTLP_PARTIAL_VALID_RAW: &str = "checkout.rw2.paired.partial_probe";
const PAIRED_OTLP_PARTIAL_DELTA_RAW: &str = "checkout.rw2.paired.partial_delta";
const PAIRED_OTLP_PARTIAL_DELTA_EXPORTED: &str = "checkout_rw2_paired_partial_delta_total";
const PAIRED_OTLP_JOB: &str = "checkout-rw2-paired-otlp";
const PAIRED_OTLP_PARTIAL_JOB: &str = "checkout-rw2-paired-partial";

const RES_PAIRED_OLD: &str = "res-rw2-old-a";
const RES_PAIRED_OTHER: &str = "res-rw2-other-x";
const RES_PAIRED_MISSING_UID: &str = "res-rw2-missing-uid";
const RES_PAIRED_NEW: &str = "res-rw2-new-b";
const RES_PAIRED_STALE_OLD: &str = "res-rw2-stale-old-a";

const PAIRED_RW2_MAX_LOOKUPS: usize = 65_536;

// Unconfirmed / cross-tenant OTLP sentinels (distinct from RW2 sentinels).
const T_PAIRED_PARTIAL_VALID: i64 = TIME_MS + 14_150;
const T_PAIRED_PARTIAL_DELTA: i64 = TIME_MS + 14_250;
const T_UNCONFIRMED_PAIRED_OTLP_ENC: i64 = TIME_MS + 14_450;
const T_UNCONFIRMED_PAIRED_OTLP_UNAVAIL: i64 = TIME_MS + 14_550;
const T_UNCONFIRMED_PAIRED_OTLP_DOWN: i64 = TIME_MS + 14_750;

const VAL_PAIRED_PARTIAL_DELTA: f64 = 6_602.0;
const VAL_UNCONFIRMED_PAIRED_OTLP_ENC: f64 = 7_802.0;
const VAL_UNCONFIRMED_PAIRED_OTLP_UNAVAIL: f64 = 7_803.0;
const VAL_UNCONFIRMED_PAIRED_OTLP_DOWN: f64 = 7_804.0;
const VAL_TENANT_B_PAIRED_OTLP: f64 = 9_401.0;

const EXPECTED_RW2_STARTS: [i64; 9] = [
    T_OLD_START_TS,
    T_OLD_START_TS,
    T_OLD_START_TS,
    0,
    T_OLD_START_TS,
    T_OLD_START_TS,
    T_OLD_START_TS,
    T_OLD_START_TS,
    T_NEW_START_TS,
];

pub(super) struct PairedOtlpFixture {
    raw_otlp_json: Vec<u8>,
    tenant_b_otlp_json: Vec<u8>,
    bad_otlp_json: Vec<u8>,
    expected_active: SeriesLedger,
    expected_unmapped: SeriesLedger,
    expected_target_info: SeriesLedger,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct PairedExportSnapshot {
    active: SeriesLedger,
    unmapped: SeriesLedger,
    target_info: SeriesLedger,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct OwnedRw2CompareReport {
    report: AttributionSnapshot,
    start_timestamp_ms: Vec<i64>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct PairedAttributionSnapshot {
    direct_primary: OwnedRw2CompareReport,
    uid_only_primary: OwnedRw2CompareReport,
    direct_secondary: OwnedRw2CompareReport,
    uid_only_secondary: OwnedRw2CompareReport,
}

const PAIRED_OTLP_RESOURCE_SPECS: &[OtlpResourceSpec] = &[
    // Resource 0: OLD Pod A (submillisecond control, exact OLD match, undeclared same-ms
    // same-value decoy, and unwitnessed GAP point).
    OtlpResourceSpec {
        service_instance_id: RES_PAIRED_OLD,
        pod_uid: Some(POD_UID_OLD),
        pod_name: POD_NAME_REUSED,
        pod_ip: IP_REUSED_ADDR,
        metrics: &[OtlpMetricSpec {
            raw_name: PAIRED_OTLP_METRIC_RAW,
            exported_name: PAIRED_OTLP_METRIC_EXPORTED,
            points: &[
                OtlpPointSpec {
                    case_id: "old_direct_subms",
                    time_unix_nano: ms_to_ns(T_OLD_OBS) + SUBMS_OFFSET_NS,
                    value: 11.0,
                },
                OtlpPointSpec {
                    case_id: "old_uid_exact",
                    time_unix_nano: ms_to_ns(T_OLD_OBS),
                    value: 21.0,
                },
                OtlpPointSpec {
                    case_id: "old_undeclared_same_ms",
                    time_unix_nano: ms_to_ns(T_OLD_OBS),
                    value: 21.0,
                },
                OtlpPointSpec {
                    case_id: "gap_old_uid",
                    time_unix_nano: ms_to_ns(T_GAP_OBS),
                    value: 22.0,
                },
            ],
        }],
    },
    // Resource 1: concurrent live OTHER Pod X for opposite-Pod UID conflict at T_OLD_OBS.
    OtlpResourceSpec {
        service_instance_id: RES_PAIRED_OTHER,
        pod_uid: Some(POD_UID_OTHER),
        pod_name: POD_NAME_OTHER,
        pod_ip: IP_OTHER_ADDR,
        metrics: &[OtlpMetricSpec {
            raw_name: PAIRED_OTLP_METRIC_RAW,
            exported_name: PAIRED_OTLP_METRIC_EXPORTED,
            points: &[OtlpPointSpec {
                case_id: "old_other_pod_conflict",
                time_unix_nano: ms_to_ns(T_OLD_OBS),
                value: 121.0,
            }],
        }],
    },
    // Resource 2: confirmed OTLP resource missing k8s.pod.uid (PrometheusOnly negative).
    OtlpResourceSpec {
        service_instance_id: RES_PAIRED_MISSING_UID,
        pod_uid: None,
        pod_name: POD_NAME_REUSED,
        pod_ip: IP_REUSED_ADDR,
        metrics: &[OtlpMetricSpec {
            raw_name: PAIRED_OTLP_METRIC_RAW,
            exported_name: PAIRED_OTLP_METRIC_EXPORTED,
            points: &[OtlpPointSpec {
                case_id: "new_missing_uid",
                time_unix_nano: ms_to_ns(T_NEW_OWN_START_OBS),
                value: 132.0,
            }],
        }],
    },
    // Resource 3: NEW Pod B after IP reuse (cross-gen start matches on direct endpoint and
    // explicit NEW UID, stale-OLD RW2 conflict counterpart, unset start match, exact own-start
    // match / undeclared decoy in primary set, +1 ms DifferentTime point, and unmapped metric).
    OtlpResourceSpec {
        service_instance_id: RES_PAIRED_NEW,
        pod_uid: Some(POD_UID_NEW),
        pod_name: POD_NAME_REUSED,
        pod_ip: IP_REUSED_ADDR,
        metrics: &[
            OtlpMetricSpec {
                raw_name: PAIRED_OTLP_METRIC_RAW,
                exported_name: PAIRED_OTLP_METRIC_EXPORTED,
                points: &[
                    OtlpPointSpec {
                        case_id: "new_direct_cross_gen_start",
                        time_unix_nano: ms_to_ns(T_NEW_CROSS_GEN_OBS),
                        value: 13.0,
                    },
                    OtlpPointSpec {
                        case_id: "new_uid_cross_gen_start",
                        time_unix_nano: ms_to_ns(T_NEW_CROSS_GEN_OBS),
                        value: 31.0,
                    },
                    OtlpPointSpec {
                        case_id: "new_vs_stale_old_rw2",
                        time_unix_nano: ms_to_ns(T_STALE_OLD_UID_IN_NEW_OBS),
                        value: 23.0,
                    },
                    OtlpPointSpec {
                        case_id: "new_direct_unset_start",
                        time_unix_nano: ms_to_ns(T_NEW_UNSET_START_OBS),
                        value: 14.0,
                    },
                    OtlpPointSpec {
                        case_id: "new_own_start_exact",
                        time_unix_nano: ms_to_ns(T_NEW_OWN_START_OBS),
                        value: 32.0,
                    },
                    OtlpPointSpec {
                        case_id: "new_own_start_diff_time",
                        time_unix_nano: ms_to_ns(T_NEW_OWN_START_OBS + 1),
                        value: 32.0,
                    },
                ],
            },
            OtlpMetricSpec {
                raw_name: PAIRED_OTLP_UNMAPPED_RAW,
                exported_name: PAIRED_OTLP_UNMAPPED_EXPORTED,
                points: &[OtlpPointSpec {
                    case_id: "new_unmapped_metric",
                    time_unix_nano: ms_to_ns(T_NEW_OWN_START_OBS),
                    value: 232.0,
                }],
            },
        ],
    },
    // Resource 4: stale OLD UID claiming reused Pod name & IP during NEW Pod B's interval
    // (OTLP-side PodUidConflict).
    OtlpResourceSpec {
        service_instance_id: RES_PAIRED_STALE_OLD,
        pod_uid: Some(POD_UID_OLD),
        pod_name: POD_NAME_REUSED,
        pod_ip: IP_REUSED_ADDR,
        metrics: &[OtlpMetricSpec {
            raw_name: PAIRED_OTLP_METRIC_RAW,
            exported_name: PAIRED_OTLP_METRIC_EXPORTED,
            points: &[OtlpPointSpec {
                case_id: "stale_old_uid_in_new_otlp",
                time_unix_nano: ms_to_ns(T_NEW_OWN_START_OBS),
                value: 332.0,
            }],
        }],
    },
];

fn paired_otlp_resource_specs() -> &'static [OtlpResourceSpec] {
    PAIRED_OTLP_RESOURCE_SPECS
}

fn declared_pair(
    series_index: usize,
    sample_index: usize,
    resource_index: usize,
    metric_index: usize,
    point_index: usize,
) -> DeclaredPair {
    DeclaredPair {
        series_index,
        source: Source::Sample(sample_index),
        resource_index,
        scope_index: 0,
        metric_index,
        point_index,
    }
}

/// Primary declaration set covering 8 of the 9 confirmed RW2 points (deliberately leaving RW2[1]
/// and 6 OTLP points—including exact same-Pod/same-ms/same-value decoys—undeclared).
fn primary_paired_declarations() -> [DeclaredPair; 8] {
    [
        declared_pair(0, 0, 0, 0, 0), // 0: Submillisecond (RW2[0] vs OTLP[0], +321_987 ns)
        declared_pair(0, 2, 3, 0, 0), // 1: SamePod (direct) / OtlpOnly (uid-only), cross-gen start
        declared_pair(0, 3, 3, 0, 3), // 2: SamePod (direct) / OtlpOnly (uid-only), unset start 0
        declared_pair(1, 0, 0, 0, 1), // 3: SamePod (OLD Pod A explicit UID)
        declared_pair(1, 1, 0, 0, 3), // 4: NeitherResolved (unwitnessed GAP on both sides)
        declared_pair(1, 2, 3, 0, 2), // 5: UidConflict (direct) / OtlpOnly (uid-only), stale OLD UID
        declared_pair(2, 0, 3, 0, 1), // 6: SamePod (NEW Pod B explicit UID, cross-gen OLD start)
        declared_pair(2, 1, 3, 0, 5), // 7: DifferentTime (both NEW Pod B, +1 ms offset)
    ]
}

/// Secondary declaration set on the same confirmed bytes verifying:
/// - RW2[0] (reused direct endpoint OLD) exact-ms SamePod (direct) / OtlpOnly (uid-only)
/// - RW2[4] (OLD Pod A) vs OTLP[4] (live OTHER Pod X) opposite-Pod UidConflict
/// - RW2[8] (NEW Pod B, own NEW start) vs OTLP[10] exact-ms SamePod
fn secondary_paired_declarations() -> [DeclaredPair; 3] {
    [
        declared_pair(0, 0, 0, 0, 1), // 0: RW2[0] vs OTLP[1] (OLD Pod A exact ms)
        declared_pair(1, 0, 1, 0, 0), // 1: RW2[4] vs OTLP[4] (OLD vs OTHER UidConflict)
        declared_pair(2, 1, 3, 0, 4), // 2: RW2[8] vs OTLP[10] (NEW Pod B own start exact ms)
    ]
}

fn build_confirmed_paired_otlp_payload() -> (Vec<u8>, SeriesLedger, SeriesLedger, SeriesLedger) {
    let mut resource_metrics = Vec::new();
    let mut expected_active = SeriesLedger::new();
    let mut expected_unmapped = SeriesLedger::new();
    let mut expected_target_info = SeriesLedger::new();

    for res in paired_otlp_resource_specs() {
        let mut attrs = vec![
            otlp_string_attr("service.name", PAIRED_OTLP_JOB),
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

                let exported_labels = label_map(&[
                    ("__name__", metric.exported_name),
                    ("instance", res.service_instance_id),
                    ("job", PAIRED_OTLP_JOB),
                    ("obs_case", point.case_id),
                ]);
                let converted_ms = (point.time_unix_nano / 1_000_000) as i64;
                let target_ledger = if metric.exported_name == PAIRED_OTLP_METRIC_EXPORTED {
                    &mut expected_active
                } else {
                    &mut expected_unmapped
                };
                let series_points = target_ledger.entry(exported_labels).or_default();
                assert!(
                    series_points
                        .insert(converted_ms, ExportValue::Float(point.value.to_bits()))
                        .is_none(),
                    "duplicate converted paired OTLP point for {}",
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
            ("job", PAIRED_OTLP_JOB),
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
                "scope": {"name": "m3-rw2-paired-check"},
                "metrics": metrics_json,
            }],
        }));
    }

    let payload = json!({ "resourceMetrics": resource_metrics });
    (
        serde_json::to_vec(&payload).expect("serialize paired OTLP JSON"),
        expected_active,
        expected_unmapped,
        expected_target_info,
    )
}

fn single_point_otlp_json(
    service_instance_id: &str,
    case_id: &str,
    timestamp_ms: i64,
    value: f64,
) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "resourceMetrics": [{
            "resource": {"attributes": [
                otlp_string_attr("service.name", PAIRED_OTLP_JOB),
                otlp_string_attr("service.instance.id", service_instance_id),
                otlp_string_attr("k8s.cluster.name", CLUSTER),
                otlp_string_attr("k8s.namespace.name", NAMESPACE),
                otlp_string_attr("k8s.pod.uid", POD_UID_OLD),
            ]},
            "scopeMetrics": [{
                "metrics": [{
                    "name": PAIRED_OTLP_METRIC_RAW,
                    "gauge": {"dataPoints": [{
                        "attributes": [otlp_string_attr("obs.case", case_id)],
                        "timeUnixNano": ms_to_ns(timestamp_ms).to_string(),
                        "asDouble": value,
                    }]}
                }]
            }]
        }]
    }))
    .expect("serialize single-point OTLP JSON")
}

fn send_unconfirmed_paired_otlp_writes(node_partial: &Node, node_reject: &Node) -> Vec<u8> {
    let otlp_path = format!("{TENANT_A_ROUTE}/api/v1/otlp/v1/metrics");

    // 1. OTLP partialSuccess (valid gauge + unsupported delta temporality sum) must never count
    //    as full write confirmation.
    let partial_bytes = serde_json::to_vec(&json!({
        "resourceMetrics": [{
            "resource": {"attributes": [
                otlp_string_attr("service.name", PAIRED_OTLP_PARTIAL_JOB),
                otlp_string_attr("service.instance.id", "res-rw2-partial"),
                otlp_string_attr("k8s.cluster.name", CLUSTER),
                otlp_string_attr("k8s.namespace.name", NAMESPACE),
                otlp_string_attr("k8s.pod.uid", POD_UID_OLD),
            ]},
            "scopeMetrics": [{
                "scope": {"name": "m3-rw2-paired-partial"},
                "metrics": [
                    {
                        "name": PAIRED_OTLP_PARTIAL_VALID_RAW,
                        "gauge": {"dataPoints": [{
                            "attributes": [otlp_string_attr("obs.case", "partial_valid")],
                            "timeUnixNano": ms_to_ns(T_PAIRED_PARTIAL_VALID).to_string(),
                            "asDouble": 6_601.0,
                        }]}
                    },
                    {
                        "name": PAIRED_OTLP_PARTIAL_DELTA_RAW,
                        "sum": {
                            "aggregationTemporality": 1,
                            "isMonotonic": true,
                            "dataPoints": [{
                                "attributes": [otlp_string_attr("obs.case", "partial_rejected_delta")],
                                "timeUnixNano": ms_to_ns(T_PAIRED_PARTIAL_DELTA).to_string(),
                                "asDouble": VAL_PAIRED_PARTIAL_DELTA,
                            }]
                        }
                    }
                ]
            }]
        }]
    }))
    .unwrap();
    let (partial_status, partial_ct, partial_body) =
        until_served("paired OTLP partialSuccess probe", || {
            send(
                node_partial,
                "POST",
                &otlp_path,
                &[("Content-Type", "application/json")],
                &partial_bytes,
            )
        });
    assert_eq!(
        (partial_status, partial_ct.as_str()),
        (200, "application/json"),
        "paired OTLP partialSuccess response: {}",
        String::from_utf8_lossy(&partial_body)
    );
    let partial_reply: Value = serde_json::from_slice(&partial_body).expect("partialSuccess JSON");
    assert_eq!(
        partial_reply["partialSuccess"]["rejectedDataPoints"], "1",
        "expected partialSuccess rejecting delta temporality: {partial_reply}"
    );
    assert!(
        partial_reply["partialSuccess"]["errorMessage"]
            .as_str()
            .unwrap_or_default()
            .contains("delta temporality"),
        "{partial_reply}"
    );
    assert!(
        !is_full_otlp_confirmation(partial_status, &partial_ct, &partial_body),
        "partialSuccess must never be accepted as full confirmation"
    );

    // 2. HTTP 400 malformed OTLP JSON must be rejected unconfirmed.
    let bad_otlp_json = b"{\"resourceMetrics\":[".to_vec();
    let (bad_status, bad_ct, bad_body) = until_served("paired malformed OTLP JSON", || {
        send(
            node_reject,
            "POST",
            &otlp_path,
            &[("Content-Type", "application/json")],
            &bad_otlp_json,
        )
    });
    assert_eq!(
        bad_status,
        400,
        "malformed paired OTLP JSON must return HTTP 400: {}",
        String::from_utf8_lossy(&bad_body)
    );
    assert!(!is_full_otlp_confirmation(bad_status, &bad_ct, &bad_body));

    // 3. HTTP 415 unsupported Content-Encoding must be rejected unconfirmed even though the body
    //    is syntactically valid OTLP JSON (raw decoding is never write confirmation).
    let enc_otlp = single_point_otlp_json(
        RES_PAIRED_OLD,
        "rejected_encoding",
        T_UNCONFIRMED_PAIRED_OTLP_ENC,
        VAL_UNCONFIRMED_PAIRED_OTLP_ENC,
    );
    let (enc_status, enc_ct, enc_body) = until_served("paired unsupported OTLP encoding", || {
        send(
            node_reject,
            "POST",
            &otlp_path,
            &[
                ("Content-Type", "application/json"),
                ("Content-Encoding", "br"),
            ],
            &enc_otlp,
        )
    });
    assert_eq!(
        enc_status,
        415,
        "unsupported paired OTLP Content-Encoding must return HTTP 415: {}",
        String::from_utf8_lossy(&enc_body)
    );
    assert!(!is_full_otlp_confirmation(enc_status, &enc_ct, &enc_body));

    bad_otlp_json
}

/// Confirms the Tenant A paired OTLP request (empty `{}` receipt, no `partialSuccess`), writes an
/// isolated Tenant B OTLP decoy, and exercises unconfirmed OTLP rejections on `rw2.rs`'s cluster.
pub(super) fn prepare_and_write(nodes: &[Node]) -> PairedOtlpFixture {
    let (raw_otlp_json, expected_active, expected_unmapped, expected_target_info) =
        build_confirmed_paired_otlp_payload();

    // Confirm Tenant A OTLP JSON via a distinct ingress node with strict full-success check.
    confirm_otlp_json_write(&nodes[1], TENANT_A_ROUTE, &raw_otlp_json);

    // Confirm isolated Tenant B OTLP decoy with matching Pod UID and observation timestamp.
    let tenant_b_otlp_json = single_point_otlp_json(
        RES_PAIRED_OLD,
        "old_uid_exact",
        T_OLD_OBS,
        VAL_TENANT_B_PAIRED_OTLP,
    );
    confirm_otlp_json_write(&nodes[2], TENANT_B_ROUTE, &tenant_b_otlp_json);

    // Negative OTLP confirmation probes (never added to the confirmed corpus).
    let bad_otlp_json = send_unconfirmed_paired_otlp_writes(&nodes[2], &nodes[0]);

    PairedOtlpFixture {
        raw_otlp_json,
        tenant_b_otlp_json,
        bad_otlp_json,
        expected_active,
        expected_unmapped,
        expected_target_info,
    }
}

pub(super) fn send_unavailable_unconfirmed_otlp_write(node: &Node, route: &str) {
    let body = single_point_otlp_json(
        RES_PAIRED_OLD,
        "unconfirmed_unavail",
        T_UNCONFIRMED_PAIRED_OTLP_UNAVAIL,
        VAL_UNCONFIRMED_PAIRED_OTLP_UNAVAIL,
    );
    let reply = send(
        node,
        "POST",
        &format!("{route}/api/v1/otlp/v1/metrics"),
        &[("Content-Type", "application/json")],
        &body,
    );
    if let Ok((status, ct, reply_body)) = reply {
        assert!(
            !is_full_otlp_confirmation(status, &ct, &reply_body) && matches!(status, 503 | 504),
            "lone survivor must refuse RF=2 paired OTLP write, got HTTP {status}: {}",
            String::from_utf8_lossy(&reply_body)
        );
    }
}

pub(super) fn assert_stopped_node_otlp_write_fails(node: &Node, route: &str) {
    let body = single_point_otlp_json(
        RES_PAIRED_OLD,
        "unconfirmed_down",
        T_UNCONFIRMED_PAIRED_OTLP_DOWN,
        VAL_UNCONFIRMED_PAIRED_OTLP_DOWN,
    );
    assert!(
        send(
            node,
            "POST",
            &format!("{route}/api/v1/otlp/v1/metrics"),
            &[("Content-Type", "application/json")],
            &body,
        )
        .is_err(),
        "paired OTLP write to stopped node must fail unconfirmed"
    );
}

pub(super) fn check_all_exports(
    stage: &str,
    nodes: &[Node],
    fixture: &PairedOtlpFixture,
) -> PairedExportSnapshot {
    let forbidden_samples = [
        (T_PAIRED_PARTIAL_DELTA, VAL_PAIRED_PARTIAL_DELTA),
        (
            T_UNCONFIRMED_PAIRED_OTLP_ENC,
            VAL_UNCONFIRMED_PAIRED_OTLP_ENC,
        ),
        (
            T_UNCONFIRMED_PAIRED_OTLP_UNAVAIL,
            VAL_UNCONFIRMED_PAIRED_OTLP_UNAVAIL,
        ),
        (
            T_UNCONFIRMED_PAIRED_OTLP_DOWN,
            VAL_UNCONFIRMED_PAIRED_OTLP_DOWN,
        ),
        (T_OLD_OBS, VAL_TENANT_B_PAIRED_OTLP),
    ];

    let mut reference: Option<PairedExportSnapshot> = None;
    for node in nodes {
        let active = export_raw_series(node, TENANT_A_ROUTE, PAIRED_OTLP_METRIC_EXPORTED);
        let unmapped = export_raw_series(node, TENANT_A_ROUTE, PAIRED_OTLP_UNMAPPED_EXPORTED);
        let delta_total =
            export_raw_series(node, TENANT_A_ROUTE, PAIRED_OTLP_PARTIAL_DELTA_EXPORTED);
        let delta_raw =
            export_raw_series(node, TENANT_A_ROUTE, "checkout_rw2_paired_partial_delta");
        let target_info = export_raw_series(
            node,
            TENANT_A_ROUTE,
            &format!(r#"target_info{{job="{PAIRED_OTLP_JOB}"}}"#),
        );

        assert_ledger_matches(
            stage,
            PAIRED_OTLP_METRIC_EXPORTED,
            &active,
            &fixture.expected_active,
        );
        assert_ledger_matches(
            stage,
            PAIRED_OTLP_UNMAPPED_EXPORTED,
            &unmapped,
            &fixture.expected_unmapped,
        );
        assert_ledger_matches(
            stage,
            "paired target_info",
            &target_info,
            &fixture.expected_target_info,
        );
        assert!(
            delta_total.is_empty() && delta_raw.is_empty(),
            "{stage}: rejected partialSuccess delta metric must never export on node {}",
            node.id
        );

        // Verify the submillisecond OTLP point landed on the floored millisecond `T_OLD_OBS` on
        // `/api/v1/export`, proving millisecond export equality does NOT cause `compare_rw2` to
        // collapse submillisecond differences in the original `timeUnixNano`.
        let subms_labels = label_map(&[
            ("__name__", PAIRED_OTLP_METRIC_EXPORTED),
            ("instance", RES_PAIRED_OLD),
            ("job", PAIRED_OTLP_JOB),
            ("obs_case", "old_direct_subms"),
        ]);
        assert_eq!(
            active[&subms_labels].get(&T_OLD_OBS),
            Some(&ExportValue::Float(11.0_f64.to_bits())),
            "{stage}: submillisecond OTLP point must export at floored millisecond"
        );

        assert_unconfirmed_absent(stage, &active, &forbidden_samples);
        assert_unconfirmed_absent(stage, &unmapped, &forbidden_samples);

        // Tenant B keeps its own isolated paired OTLP series with exact value.
        let b_otlp = export_raw_series(node, TENANT_B_ROUTE, PAIRED_OTLP_METRIC_EXPORTED);
        assert_eq!(
            b_otlp.len(),
            1,
            "{stage}: tenant B paired OTLP series count"
        );
        assert_eq!(
            b_otlp.values().next().unwrap().get(&T_OLD_OBS),
            Some(&ExportValue::Float(VAL_TENANT_B_PAIRED_OTLP.to_bits())),
            "{stage}: tenant B paired OTLP value"
        );

        let snap = PairedExportSnapshot {
            active,
            unmapped,
            target_info,
        };
        if let Some(prev) = &reference {
            assert_eq!(
                &snap, prev,
                "{stage}: node {} paired OTLP export drift",
                node.id
            );
        } else {
            reference = Some(snap);
        }
    }
    reference.unwrap()
}

fn snapshot_rw2_report(rw2_report: &Rw2Report<'_>) -> OwnedRw2CompareReport {
    OwnedRw2CompareReport {
        report: snapshot_report(&rw2_report.report),
        start_timestamp_ms: rw2_report.start_timestamp_ms.clone(),
    }
}

fn expected_otlp_rows<'a>(
    old_pod: &'a PodPlacement<'a>,
    other_pod: &'a PodPlacement<'a>,
    new_pod: &'a PodPlacement<'a>,
) -> [ExpectedOtlpRow<'a>; 14] {
    [
        ExpectedOtlpRow {
            resource_index: 0,
            metric_index: 0,
            point_index: 0,
            time_unix_nano: ms_to_ns(T_OLD_OBS) + SUBMS_OFFSET_NS,
            registered_metric: true,
            placement: Ok(old_pod),
        },
        ExpectedOtlpRow {
            resource_index: 0,
            metric_index: 0,
            point_index: 1,
            time_unix_nano: ms_to_ns(T_OLD_OBS),
            registered_metric: true,
            placement: Ok(old_pod),
        },
        ExpectedOtlpRow {
            resource_index: 0,
            metric_index: 0,
            point_index: 2,
            time_unix_nano: ms_to_ns(T_OLD_OBS),
            registered_metric: true,
            placement: Ok(old_pod),
        },
        ExpectedOtlpRow {
            resource_index: 0,
            metric_index: 0,
            point_index: 3,
            time_unix_nano: ms_to_ns(T_GAP_OBS),
            registered_metric: true,
            placement: Err(otlp::Unresolved::HistoryGap),
        },
        ExpectedOtlpRow {
            resource_index: 1,
            metric_index: 0,
            point_index: 0,
            time_unix_nano: ms_to_ns(T_OLD_OBS),
            registered_metric: true,
            placement: Ok(other_pod),
        },
        ExpectedOtlpRow {
            resource_index: 2,
            metric_index: 0,
            point_index: 0,
            time_unix_nano: ms_to_ns(T_NEW_OWN_START_OBS),
            registered_metric: true,
            placement: Err(otlp::Unresolved::MissingPodUid),
        },
        ExpectedOtlpRow {
            resource_index: 3,
            metric_index: 0,
            point_index: 0,
            time_unix_nano: ms_to_ns(T_NEW_CROSS_GEN_OBS),
            registered_metric: true,
            placement: Ok(new_pod),
        },
        ExpectedOtlpRow {
            resource_index: 3,
            metric_index: 0,
            point_index: 1,
            time_unix_nano: ms_to_ns(T_NEW_CROSS_GEN_OBS),
            registered_metric: true,
            placement: Ok(new_pod),
        },
        ExpectedOtlpRow {
            resource_index: 3,
            metric_index: 0,
            point_index: 2,
            time_unix_nano: ms_to_ns(T_STALE_OLD_UID_IN_NEW_OBS),
            registered_metric: true,
            placement: Ok(new_pod),
        },
        ExpectedOtlpRow {
            resource_index: 3,
            metric_index: 0,
            point_index: 3,
            time_unix_nano: ms_to_ns(T_NEW_UNSET_START_OBS),
            registered_metric: true,
            placement: Ok(new_pod),
        },
        ExpectedOtlpRow {
            resource_index: 3,
            metric_index: 0,
            point_index: 4,
            time_unix_nano: ms_to_ns(T_NEW_OWN_START_OBS),
            registered_metric: true,
            placement: Ok(new_pod),
        },
        ExpectedOtlpRow {
            resource_index: 3,
            metric_index: 0,
            point_index: 5,
            time_unix_nano: ms_to_ns(T_NEW_OWN_START_OBS + 1),
            registered_metric: true,
            placement: Ok(new_pod),
        },
        ExpectedOtlpRow {
            resource_index: 3,
            metric_index: 1,
            point_index: 0,
            time_unix_nano: ms_to_ns(T_NEW_OWN_START_OBS),
            registered_metric: false,
            placement: Ok(new_pod),
        },
        ExpectedOtlpRow {
            resource_index: 4,
            metric_index: 0,
            point_index: 0,
            time_unix_nano: ms_to_ns(T_NEW_OWN_START_OBS),
            registered_metric: true,
            placement: Err(otlp::Unresolved::PodUidConflict),
        },
    ]
}

fn assert_independent_rw2_and_otlp_rows<'a>(
    stage: &str,
    rw2_report: &Rw2Report<'a>,
    owner_a: EntityScope<'a>,
    expected_prom_placements: &[Result<(Evidence, PodPlacement<'a>), prom::Unresolved>; 9],
    expected_otlp: &[ExpectedOtlpRow<'a>; 14],
) {
    let report = &rw2_report.report;
    assert_eq!(report.owner, owner_a, "{stage}: report owner mismatch");
    assert_eq!(
        (report.prometheus.len(), report.otlp.len()),
        (9, 14),
        "{stage}: paired row counts"
    );
    assert_eq!(
        rw2_report.start_timestamp_ms.as_slice(),
        EXPECTED_RW2_STARTS.as_slice(),
        "{stage}: RW2 start_timestamp_ms mismatch"
    );

    let expected_prom_coords = [
        (0usize, Source::Sample(0), T_OLD_OBS),
        (0, Source::Sample(1), T_GAP_OBS),
        (0, Source::Sample(2), T_NEW_CROSS_GEN_OBS),
        (0, Source::Sample(3), T_NEW_UNSET_START_OBS),
        (1, Source::Sample(0), T_OLD_OBS),
        (1, Source::Sample(1), T_GAP_OBS),
        (1, Source::Sample(2), T_STALE_OLD_UID_IN_NEW_OBS),
        (2, Source::Sample(0), T_NEW_CROSS_GEN_OBS),
        (2, Source::Sample(1), T_NEW_OWN_START_OBS),
    ];
    for (idx, (&(series_index, source, ts), &placement)) in expected_prom_coords
        .iter()
        .zip(expected_prom_placements.iter())
        .enumerate()
    {
        let row = report.prometheus[idx];
        assert_eq!(row.series_index, series_index, "{stage} prom[{idx}]");
        assert!(row.registered_metric, "{stage} prom[{idx}]");
        assert_eq!(row.point.source, source, "{stage} prom[{idx}]");
        assert_eq!(row.point.timestamp_ms, ts, "{stage} prom[{idx}]");
        assert_eq!(row.point.placement, placement, "{stage} prom[{idx}]");
    }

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
}

fn assert_declared_pairs(
    stage: &str,
    report: &Report<'_>,
    declarations: &[DeclaredPair],
    expected_pairs: &[(usize, usize, Outcome)],
) {
    assert_eq!(
        declarations.len(),
        expected_pairs.len(),
        "{stage}: declaration count"
    );
    let mut paired_prom = vec![false; report.prometheus.len()];
    let mut paired_otlp = vec![false; report.otlp.len()];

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
            declarations[decl_idx],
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
        paired_prom[pi] = true;
        paired_otlp[oi] = true;
    }

    for (pi, was_paired) in paired_prom.into_iter().enumerate() {
        if !was_paired {
            assert_eq!(
                report.prometheus[pi].pair, None,
                "{stage}: undeclared RW2 row prom[{pi}] must stay unpaired"
            );
        }
    }
    for (oi, was_paired) in paired_otlp.into_iter().enumerate() {
        if !was_paired {
            assert_eq!(
                report.otlp[oi].pair, None,
                "{stage}: undeclared OTLP row otlp[{oi}] must stay unpaired"
            );
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn verify_compare_rw2_replay(
    stage: &str,
    owner_a: EntityScope<'static>,
    owner_b: EntityScope<'static>,
    exported_rw2: &SeriesLedger,
    raw_rw2: &[u8],
    tenant_b_rw2: &[u8],
    bad_rw2_raw: &[u8],
    fixture: &PairedOtlpFixture,
) -> PairedAttributionSnapshot {
    // Re-confirm that the client-side directory projection is strictly scoped to the confirmed
    // `RW2_METRIC` export from real `/api/v1/export` (exact metric name filter, never weakening
    // the full ledger).
    assert_eq!(exported_rw2.len(), 3, "{stage}: expected 3 RW2 series");
    assert!(
        exported_rw2
            .keys()
            .all(|labels| labels.get("__name__").map(String::as_str) == Some(RW2_METRIC)),
        "{stage}: exported_rw2 projection must contain only {RW2_METRIC}"
    );
    let client_directory = build_client_export_directory_view(owner_a.scope, exported_rw2);

    let versions = authorized_pod_versions(owner_a);
    let settled_history = MetricHistory::build(owner_a, &versions, ENTITY_BUDGET).unwrap();

    let direct_endpoint_binding = PromBinding {
        owner: owner_a,
        metric: RW2_METRIC,
        cluster_label: "cluster",
        namespace_label: "namespace",
        pod_uid_labels: &["pod_uid"],
        pod_name_label: None,
        direct_endpoint_label: Some("instance"),
    };
    let explicit_uid_only_binding = PromBinding {
        direct_endpoint_label: None,
        ..direct_endpoint_binding
    };

    let primary_decls = primary_paired_declarations();
    let secondary_decls = secondary_paired_declarations();
    let prom_auth = Authorized {
        owner: owner_a,
        input: raw_rw2,
    };
    let otlp_auth = Authorized {
        owner: owner_a,
        input: OtlpInput::Json(fixture.raw_otlp_json.as_slice()),
    };

    // 1. Default-off guarantee: unregistered MetricResolver refuses compare_rw2.
    assert_eq!(
        MetricResolver::default().compare_rw2(
            prom_auth,
            otlp_auth,
            &primary_decls,
            COMPARE_LIMITS,
            PAIRED_RW2_MAX_LOOKUPS,
        ),
        Err(CompareError::Disabled),
        "{stage}: MetricResolver::compare_rw2 must be disabled by default"
    );

    // 2. Cross-tenant registration rejection.
    assert_eq!(
        MetricResolver::register(
            &settled_history,
            PromBinding {
                owner: owner_b,
                ..direct_endpoint_binding
            },
            PAIRED_OTLP_METRIC_RAW,
            &client_directory,
            CLIENT_VIEW_WATERMARK,
            ENTITY_BUDGET,
        )
        .err(),
        Some(EntityError::ScopeMismatch),
        "{stage}: cross-tenant MetricResolver::register must fail"
    );

    let direct_resolver = MetricResolver::register(
        &settled_history,
        direct_endpoint_binding,
        PAIRED_OTLP_METRIC_RAW,
        &client_directory,
        CLIENT_VIEW_WATERMARK,
        ENTITY_BUDGET,
    )
    .unwrap();
    let uid_only_resolver = MetricResolver::register(
        &settled_history,
        explicit_uid_only_binding,
        PAIRED_OTLP_METRIC_RAW,
        &client_directory,
        CLIENT_VIEW_WATERMARK,
        ENTITY_BUDGET,
    )
    .unwrap();

    // 3. Cross-tenant compare_rw2 rejection (including real confirmed Tenant B RW2 / OTLP bytes).
    for (bad_prom, bad_otlp) in [
        (
            Authorized {
                owner: owner_b,
                input: tenant_b_rw2,
            },
            otlp_auth,
        ),
        (
            prom_auth,
            Authorized {
                owner: owner_b,
                input: OtlpInput::Json(fixture.tenant_b_otlp_json.as_slice()),
            },
        ),
        (
            Authorized {
                owner: owner_b,
                input: raw_rw2,
            },
            otlp_auth,
        ),
        (
            prom_auth,
            Authorized {
                owner: owner_b,
                input: OtlpInput::Json(fixture.raw_otlp_json.as_slice()),
            },
        ),
    ] {
        assert_eq!(
            direct_resolver.compare_rw2(
                bad_prom,
                bad_otlp,
                &primary_decls,
                COMPARE_LIMITS,
                PAIRED_RW2_MAX_LOOKUPS,
            ),
            Err(CompareError::Entity(EntityError::ScopeMismatch)),
            "{stage}: cross-tenant compare_rw2 must fail"
        );
    }

    // 4. Malformed unconfirmed RW2 (HTTP 400), malformed unconfirmed OTLP JSON (HTTP 400),
    //    RW1-encoded bytes, reused coordinates, and unknown coordinates must all fail cleanly.
    assert!(
        matches!(
            direct_resolver.compare_rw2(
                Authorized {
                    owner: owner_a,
                    input: bad_rw2_raw,
                },
                otlp_auth,
                &primary_decls,
                COMPARE_LIMITS,
                PAIRED_RW2_MAX_LOOKUPS,
            ),
            Err(CompareError::InvalidRemoteWrite(_))
        ),
        "{stage}: malformed rejected RW2 payload must fail compare_rw2"
    );
    assert_eq!(
        direct_resolver.compare_rw2(
            prom_auth,
            Authorized {
                owner: owner_a,
                input: OtlpInput::Json(fixture.bad_otlp_json.as_slice()),
            },
            &primary_decls,
            COMPARE_LIMITS,
            PAIRED_RW2_MAX_LOOKUPS,
        ),
        Err(CompareError::InvalidOtlp),
        "{stage}: malformed rejected OTLP JSON must fail compare_rw2"
    );
    let mut rw1_bytes = Vec::new();
    encode_series(
        &mut rw1_bytes,
        &[
            ("__name__", RW2_METRIC),
            ("cluster", CLUSTER),
            ("instance", IP_REUSED_ENDPOINT),
            ("namespace", NAMESPACE),
            ("pod_uid", POD_UID_OLD),
        ],
        &[Sample {
            timestamp: T_OLD_OBS,
            value: 1.0,
        }],
    );
    assert!(
        matches!(
            direct_resolver.compare_rw2(
                Authorized {
                    owner: owner_a,
                    input: rw1_bytes.as_slice(),
                },
                otlp_auth,
                &primary_decls,
                COMPARE_LIMITS,
                PAIRED_RW2_MAX_LOOKUPS,
            ),
            Err(CompareError::InvalidRemoteWrite(_))
        ),
        "{stage}: RW1 bytes must be rejected by compare_rw2"
    );
    assert_eq!(
        direct_resolver.compare_rw2(
            prom_auth,
            otlp_auth,
            &[primary_decls[0], primary_decls[0]],
            COMPARE_LIMITS,
            PAIRED_RW2_MAX_LOOKUPS,
        ),
        Err(CompareError::ReusedCoordinate(1)),
        "{stage}: reused declaration coordinate must fail"
    );
    assert_eq!(
        direct_resolver.compare_rw2(
            prom_auth,
            otlp_auth,
            &[DeclaredPair {
                series_index: 99,
                ..primary_decls[0]
            }],
            COMPARE_LIMITS,
            PAIRED_RW2_MAX_LOOKUPS,
        ),
        Err(CompareError::UnknownCoordinate(0)),
        "{stage}: unknown RW2 coordinate must fail"
    );
    assert_eq!(
        direct_resolver.compare_rw2(
            prom_auth,
            otlp_auth,
            &[DeclaredPair {
                point_index: 99,
                ..primary_decls[0]
            }],
            COMPARE_LIMITS,
            PAIRED_RW2_MAX_LOOKUPS,
        ),
        Err(CompareError::UnknownCoordinate(0)),
        "{stage}: unknown OTLP coordinate must fail"
    );

    // 5. Empty declarations: no automatic cross-source merging even on identical Pod, millisecond,
    //    and value; independent evidence and RW2 start timestamps are preserved verbatim.
    let unpaired = direct_resolver
        .compare_rw2(
            prom_auth,
            otlp_auth,
            &[],
            COMPARE_LIMITS,
            PAIRED_RW2_MAX_LOOKUPS,
        )
        .unwrap();
    assert_eq!(
        (unpaired.report.prometheus.len(), unpaired.report.otlp.len()),
        (9, 14),
        "{stage}: unpaired counts"
    );
    assert_eq!(
        unpaired.start_timestamp_ms.as_slice(),
        EXPECTED_RW2_STARTS.as_slice(),
        "{stage}: unpaired start timestamps"
    );
    assert!(
        unpaired.report.prometheus.iter().all(|r| r.pair.is_none()),
        "{stage}: undeclared RW2 rows must never auto-pair"
    );
    assert!(
        unpaired.report.otlp.iter().all(|r| r.pair.is_none()),
        "{stage}: undeclared OTLP rows must never auto-pair"
    );

    // 6. Pre-witnessed history (no right-witnessed interval): zero SamePod matches despite
    //    confirmed writes on both sides, while Submillisecond and DifferentTime still hold.
    let mut early_row = versions[0];
    early_row.valid_until_ms = None;
    let early_history = MetricHistory::build(owner_a, &[early_row], ENTITY_BUDGET).unwrap();
    let early_resolver = MetricResolver::register(
        &early_history,
        direct_endpoint_binding,
        PAIRED_OTLP_METRIC_RAW,
        &client_directory,
        CLIENT_VIEW_WATERMARK,
        ENTITY_BUDGET,
    )
    .unwrap();
    let early_rw2 = early_resolver
        .compare_rw2(
            prom_auth,
            otlp_auth,
            &primary_decls,
            COMPARE_LIMITS,
            PAIRED_RW2_MAX_LOOKUPS,
        )
        .unwrap();
    assert_eq!(
        early_rw2.start_timestamp_ms.as_slice(),
        EXPECTED_RW2_STARTS.as_slice(),
        "{stage}: early history start timestamps"
    );
    assert_declared_pairs(
        &format!("{stage} early-history"),
        &early_rw2.report,
        &primary_decls,
        &[
            (0, 0, Outcome::Submillisecond),
            (2, 6, Outcome::NeitherResolved),
            (3, 9, Outcome::NeitherResolved),
            (4, 1, Outcome::NeitherResolved),
            (5, 3, Outcome::NeitherResolved),
            (6, 8, Outcome::NeitherResolved),
            (7, 7, Outcome::NeitherResolved),
            (8, 11, Outcome::DifferentTime),
        ],
    );

    let (old_pod, other_pod, new_pod) = expected_placements(owner_a);
    let expected_otlp = expected_otlp_rows(&old_pod, &other_pod, &new_pod);

    let expected_direct_prom = [
        Ok((Evidence::DirectEndpoint, old_pod)),
        Err(prom::Unresolved::HistoryGap),
        Ok((Evidence::DirectEndpoint, new_pod)),
        Ok((Evidence::DirectEndpoint, new_pod)),
        Ok((Evidence::PodUid, old_pod)),
        Err(prom::Unresolved::HistoryGap),
        Err(prom::Unresolved::PodUidConflict),
        Ok((Evidence::PodUid, new_pod)),
        Ok((Evidence::PodUid, new_pod)),
    ];
    let expected_uid_only_prom = [
        Err(prom::Unresolved::NoTrustedIdentity),
        Err(prom::Unresolved::NoTrustedIdentity),
        Err(prom::Unresolved::NoTrustedIdentity),
        Err(prom::Unresolved::NoTrustedIdentity),
        Ok((Evidence::PodUid, old_pod)),
        Err(prom::Unresolved::HistoryGap),
        Err(prom::Unresolved::HistoryGap),
        Ok((Evidence::PodUid, new_pod)),
        Ok((Evidence::PodUid, new_pod)),
    ];

    // 7. Settled direct-endpoint primary compare_rw2 check.
    let direct_primary = direct_resolver
        .compare_rw2(
            prom_auth,
            otlp_auth,
            &primary_decls,
            COMPARE_LIMITS,
            PAIRED_RW2_MAX_LOOKUPS,
        )
        .unwrap();
    assert_independent_rw2_and_otlp_rows(
        &format!("{stage} direct-primary"),
        &direct_primary,
        owner_a,
        &expected_direct_prom,
        &expected_otlp,
    );
    // Independent rows must be identical before and after adding declarations.
    for (paired_row, unpaired_row) in direct_primary
        .report
        .prometheus
        .iter()
        .zip(&unpaired.report.prometheus)
    {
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
    for (paired_row, unpaired_row) in direct_primary.report.otlp.iter().zip(&unpaired.report.otlp) {
        assert_eq!(paired_row.point, unpaired_row.point, "{stage}");
        assert_eq!(
            paired_row.registered_metric, unpaired_row.registered_metric,
            "{stage}"
        );
    }
    assert_declared_pairs(
        &format!("{stage} direct-primary"),
        &direct_primary.report,
        &primary_decls,
        &[
            (0, 0, Outcome::Submillisecond),
            (2, 6, Outcome::SamePod),
            (3, 9, Outcome::SamePod),
            (4, 1, Outcome::SamePod),
            (5, 3, Outcome::NeitherResolved),
            (6, 8, Outcome::UidConflict),
            (7, 7, Outcome::SamePod),
            (8, 11, Outcome::DifferentTime),
        ],
    );

    // 8. Settled explicit-UID-only primary compare_rw2 check: reused-endpoint series 0 stays
    //    NoTrustedIdentity (turning NEW direct matches into OtlpOnly), while explicit-UID
    //    OLD/NEW SamePod (including cross-gen start), GAP NeitherResolved, Submillisecond, and
    //    DifferentTime hold.
    let uid_only_primary = uid_only_resolver
        .compare_rw2(
            prom_auth,
            otlp_auth,
            &primary_decls,
            COMPARE_LIMITS,
            PAIRED_RW2_MAX_LOOKUPS,
        )
        .unwrap();
    assert_independent_rw2_and_otlp_rows(
        &format!("{stage} uid-only-primary"),
        &uid_only_primary,
        owner_a,
        &expected_uid_only_prom,
        &expected_otlp,
    );
    assert_declared_pairs(
        &format!("{stage} uid-only-primary"),
        &uid_only_primary.report,
        &primary_decls,
        &[
            (0, 0, Outcome::Submillisecond),
            (2, 6, Outcome::OtlpOnly),
            (3, 9, Outcome::OtlpOnly),
            (4, 1, Outcome::SamePod),
            (5, 3, Outcome::NeitherResolved),
            (6, 8, Outcome::OtlpOnly),
            (7, 7, Outcome::SamePod),
            (8, 11, Outcome::DifferentTime),
        ],
    );

    // 9. Secondary declarations on the exact same confirmed bytes: verify RW2[0] exact-ms OLD
    //    SamePod (direct) / OtlpOnly (uid-only), live opposite-Pod UidConflict (OLD vs OTHER),
    //    and RW2[8] own NEW start exact-ms SamePod.
    let direct_secondary = direct_resolver
        .compare_rw2(
            prom_auth,
            otlp_auth,
            &secondary_decls,
            COMPARE_LIMITS,
            PAIRED_RW2_MAX_LOOKUPS,
        )
        .unwrap();
    assert_independent_rw2_and_otlp_rows(
        &format!("{stage} direct-secondary"),
        &direct_secondary,
        owner_a,
        &expected_direct_prom,
        &expected_otlp,
    );
    assert_declared_pairs(
        &format!("{stage} direct-secondary"),
        &direct_secondary.report,
        &secondary_decls,
        &[
            (0, 1, Outcome::SamePod),
            (4, 4, Outcome::UidConflict),
            (8, 10, Outcome::SamePod),
        ],
    );

    let uid_only_secondary = uid_only_resolver
        .compare_rw2(
            prom_auth,
            otlp_auth,
            &secondary_decls,
            COMPARE_LIMITS,
            PAIRED_RW2_MAX_LOOKUPS,
        )
        .unwrap();
    assert_independent_rw2_and_otlp_rows(
        &format!("{stage} uid-only-secondary"),
        &uid_only_secondary,
        owner_a,
        &expected_uid_only_prom,
        &expected_otlp,
    );
    assert_declared_pairs(
        &format!("{stage} uid-only-secondary"),
        &uid_only_secondary.report,
        &secondary_decls,
        &[
            (0, 1, Outcome::OtlpOnly),
            (4, 4, Outcome::UidConflict),
            (8, 10, Outcome::SamePod),
        ],
    );

    // 10. OTLP-side single-pair edge outcomes against RW2[8] (explicit NEW Pod B with own start):
    //     stale OLD UID in NEW interval (UidConflict), missing k8s.pod.uid (PrometheusOnly), and
    //     unregistered OTLP metric name (UnmappedMetric) under both bindings.
    let single_pair_cases = [
        (
            "otlp-stale-old-uid-conflict",
            declared_pair(2, 1, 4, 0, 0),
            13usize,
            Outcome::UidConflict,
        ),
        (
            "otlp-missing-pod-uid",
            declared_pair(2, 1, 2, 0, 0),
            5usize,
            Outcome::PrometheusOnly,
        ),
        (
            "otlp-unmapped-metric",
            declared_pair(2, 1, 3, 1, 0),
            12usize,
            Outcome::UnmappedMetric,
        ),
    ];
    for (case_label, pair_decl, expected_oi, expected_outcome) in single_pair_cases {
        for (binding_label, resolver) in [
            ("direct", &direct_resolver),
            ("uid-only", &uid_only_resolver),
        ] {
            let single = resolver
                .compare_rw2(
                    prom_auth,
                    otlp_auth,
                    &[pair_decl],
                    COMPARE_LIMITS,
                    PAIRED_RW2_MAX_LOOKUPS,
                )
                .unwrap();
            assert_eq!(
                single.start_timestamp_ms.as_slice(),
                EXPECTED_RW2_STARTS.as_slice(),
                "{stage} {binding_label} {case_label}: start timestamps"
            );
            assert_declared_pairs(
                &format!("{stage} {binding_label} {case_label}"),
                &single.report,
                &[pair_decl],
                &[(8, expected_oi, expected_outcome)],
            );
        }
    }

    PairedAttributionSnapshot {
        direct_primary: snapshot_rw2_report(&direct_primary),
        uid_only_primary: snapshot_rw2_report(&uid_only_primary),
        direct_secondary: snapshot_rw2_report(&direct_secondary),
        uid_only_secondary: snapshot_rw2_report(&uid_only_secondary),
    }
}
