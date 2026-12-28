// SPDX-License-Identifier: Apache-2.0
//! Real OTLP decode, query-time placement and ordinary Remote Write conversion.

use hourwing_remote::{for_each_series, otlp, SeriesBuf};
use hourwing_tablet_contract::series::entity::{
    Entity, EntityError, EntityQuery, EntityScope, PodPlacement,
};
use hourwing_tablet_contract::series::otlp_entity::{
    OtlpEntityHistory, PointResolution, Unresolved,
};
use hourwing_tablet_contract::{
    CanonicalLabel, Epoch, OriginSeq, ReadWatermark, ReplicaSeriesDirectory, ScopeId, SeriesDef,
    SeriesId, SlotId, SlotRange, TabletId, TabletSeq, TimeRange,
};
use std::mem::size_of;

const BYTES: usize = 1 << 20;
const OWNER: EntityScope<'static> = EntityScope {
    scope: ScopeId(2),
    cluster: Some("east"),
    namespace: "prod",
};
const OLD: PodPlacement<'static> = PodPlacement {
    owner: OWNER,
    deployment_uid: "deployment-a",
    replica_set_uid: "rs-a",
    pod_uid: "pod-a",
    node_uid: "node-a",
    pod: "checkout-pod",
    instance: "192.0.2.8:8080",
    from_ms: 10,
    until_ms: Some(20),
};
const NEW: PodPlacement<'static> = PodPlacement {
    deployment_uid: "deployment-b",
    replica_set_uid: "rs-b",
    pod_uid: "pod-b",
    node_uid: "node-b",
    from_ms: 20,
    until_ms: Some(30),
    ..OLD
};
const HISTORY: &[PodPlacement<'static>] = &[NEW, OLD];
const ANCHOR: &str = r#"
    {"key":"k8s.cluster.name","value":{"stringValue":"east"}},
    {"key":"k8s.namespace.name","value":{"stringValue":"prod"}},
    {"key":"k8s.pod.uid","value":{"stringValue":"pod-a"}}"#;
const ALIASES: &str = r#"
    {"key":"k8s.pod.name","value":{"stringValue":"checkout-pod"}},
    {"key":"k8s.pod.ip","value":{"stringValue":"192.0.2.8"}},
    {"key":"service.name","value":{"stringValue":"checkout"}},
    {"key":"service.instance.id","value":{"stringValue":"192.0.2.8:8080"}}"#;
const ONE: &str = r#"{"timeUnixNano":"19999999","asInt":"1"}"#;

fn gauge(attributes: &str, points: &str) -> String {
    r#"{"resource":{"attributes":[ATTRS]},"scopeMetrics":[{"metrics":[
        {"name":"load","gauge":{"dataPoints":[POINTS]}}
    ]}]}"#
        .replace("ATTRS", attributes)
        .replace("POINTS", points)
}

fn decode(resources: &str) -> otlp::Request<'static> {
    let json = format!(r#"{{"resourceMetrics":[{resources}]}}"#);
    otlp::decode_json(json.as_bytes()).unwrap()
}

fn history() -> OtlpEntityHistory<'static> {
    OtlpEntityHistory::build(OWNER, HISTORY, BYTES).unwrap()
}

#[test]
fn observations_keep_wire_order_and_never_follow_a_reused_name_or_ip() {
    let attrs = format!("{ANCHOR},{ALIASES}");
    let old = gauge(
        &attrs,
        r#"{"startTimeUnixNano":"10000000","timeUnixNano":"20000000","asInt":"1"},
           {"timeUnixNano":"19999999","asInt":"2"},
           {"timeUnixNano":"10000000","asInt":"3"},
           {"timeUnixNano":"9999999","asInt":"4"},
           {"timeUnixNano":"19000000","asInt":"5"}"#,
    );
    let new = gauge(
        &attrs.replace("pod-a", "pod-b"),
        r#"{"timeUnixNano":"20000000","asInt":"6"},
           {"timeUnixNano":"19999999","asInt":"7"},
           {"timeUnixNano":"30000000","asInt":"8"}"#,
    );
    let request = decode(&format!("{old},{new}"));
    let rows = history().resolve(OWNER.scope, &request, BYTES).unwrap();
    assert_eq!(
        rows.iter()
            .map(|r| (
                r.resource_index,
                r.point_index,
                r.time_unix_nano,
                r.placement
            ))
            .collect::<Vec<_>>(),
        [
            (0, 0, 20_000_000, Err(Unresolved::PodUidConflict)),
            (0, 1, 19_999_999, Ok(&OLD)),
            (0, 2, 10_000_000, Ok(&OLD)),
            (0, 3, 9_999_999, Err(Unresolved::HistoryGap)),
            (0, 4, 19_000_000, Ok(&OLD)),
            (1, 0, 20_000_000, Ok(&NEW)),
            (1, 1, 19_999_999, Err(Unresolved::PodUidConflict)),
            (1, 2, 30_000_000, Err(Unresolved::HistoryGap)),
        ]
    );
}

#[test]
fn nanosecond_edges_agree_with_exact_lifetimes_even_above_float_precision() {
    let attrs = format!(
        r#"{ANCHOR},{{"key":"service.instance.id","value":{{"stringValue":"opaque"}}}},
           {{"key":"service.name","value":{{"stringValue":"unrelated"}}}}"#
    );
    for cut in [20_i64, 1_700_000_000_123, i64::MAX / 1_000_000 - 2] {
        let old = PodPlacement {
            from_ms: cut - 1,
            until_ms: Some(cut),
            ..OLD
        };
        let new = PodPlacement {
            from_ms: cut,
            until_ms: Some(cut + 1),
            ..NEW
        };
        let boundary = cut * 1_000_000;
        let points = [-1_000_001_i64, -1_000_000, -1, 0, 1, 999_999, 1_000_000]
            .map(|offset| ONE.replace("19999999", &(boundary + offset).to_string()))
            .join(",");
        let a = gauge(&attrs, &points);
        let b = gauge(&attrs.replace("pod-a", "pod-b"), &points);
        let request = decode(&format!("{a},{b}"));
        for records in [[old, new], [new, old]] {
            let view = OtlpEntityHistory::build(OWNER, &records, BYTES).unwrap();
            let rows = view.resolve(OWNER.scope, &request, BYTES).unwrap();
            assert_eq!(rows.len(), 14);
            for row in rows {
                let expected = [old, new][row.resource_index];
                let ns = i128::from(row.time_unix_nano);
                let start = i128::from(expected.from_ms) * 1_000_000;
                let end = i128::from(expected.until_ms.unwrap()) * 1_000_000;
                assert_eq!(
                    row.placement.ok(),
                    (start..end).contains(&ns).then_some(&expected)
                );
            }
        }
    }
}

#[test]
fn protobuf_point_can_be_resolved_again_after_a_late_watch() {
    // ExportMetricsServiceRequest, east/prod/pod-a, Gauge "up" = 1 at 10 ms.
    let request = otlp::decode_protobuf(
        b"\x0a\x72\x0a\x52\
          \x0a\x1a\x0a\x10k8s.cluster.name\x12\x06\x0a\x04east\
          \x0a\x1c\x0a\x12k8s.namespace.name\x12\x06\x0a\x04prod\
          \x0a\x16\x0a\x0bk8s.pod.uid\x12\x07\x0a\x05pod-a\
          \x12\x1c\x12\x1a\x0a\x02up\x2a\x14\x0a\x12\
          \x19\x80\x96\x98\x00\x00\x00\x00\x00\
          \x31\x01\x00\x00\x00\x00\x00\x00\x00",
    )
    .unwrap();
    let empty = OtlpEntityHistory::build(OWNER, &[], BYTES).unwrap();
    let before = empty.resolve(OWNER.scope, &request, BYTES).unwrap();
    assert_eq!(before[0].placement, Err(Unresolved::HistoryGap));
    let after = history().resolve(OWNER.scope, &request, BYTES).unwrap();
    assert_eq!(after.len(), 1);
    assert_eq!(after[0].time_unix_nano, 10_000_000);
    assert_eq!(after[0].placement, Ok(&OLD));
}

#[test]
fn authenticated_scope_is_independent_of_resource_and_instrumentation_scope() {
    let attrs = format!(
        r#"{ANCHOR},{{"key":"scope_id","value":{{"intValue":"3"}}}},
           {{"key":"tenant","value":{{"stringValue":"other"}}}}"#
    );
    let request = decode(&gauge(&attrs, ONE));
    let other = EntityScope {
        scope: ScopeId(3),
        ..OWNER
    };
    let records = [PodPlacement {
        owner: other,
        node_uid: "foreign-node",
        ..OLD
    }];
    let foreign = OtlpEntityHistory::build(other, &records, BYTES).unwrap();
    let local = history();
    assert_eq!(
        local.resolve(other.scope, &request, BYTES),
        Err(EntityError::ScopeMismatch)
    );
    assert_eq!(
        foreign.resolve(OWNER.scope, &request, BYTES),
        Err(EntityError::ScopeMismatch)
    );
    let local_rows = local.resolve(OWNER.scope, &request, BYTES).unwrap();
    let other_rows = foreign.resolve(other.scope, &request, BYTES).unwrap();
    assert_eq!(local_rows[0].placement, Ok(&OLD));
    assert_eq!(other_rows[0].placement, Ok(&records[0]));
    for wrong in [
        other,
        EntityScope {
            cluster: Some("west"),
            ..OWNER
        },
        EntityScope {
            namespace: "test",
            ..OWNER
        },
    ] {
        assert!(matches!(
            OtlpEntityHistory::build(wrong, HISTORY, BYTES),
            Err(EntityError::ScopeMismatch)
        ));
    }
}

#[test]
fn resource_identity_requires_unambiguous_strings_from_the_right_issuer() {
    let attrs = format!("{ANCHOR},{ALIASES}");
    let index = history();
    for (bad, reason) in [
        (
            attrs.replace("k8s.cluster.name", "cluster"),
            Unresolved::MissingCluster,
        ),
        (
            attrs.replace("k8s.namespace.name", "service.namespace"),
            Unresolved::MissingNamespace,
        ),
        (
            attrs.replace("k8s.pod.uid", "pod_uid"),
            Unresolved::MissingPodUid,
        ),
        (attrs.replace("east", "west"), Unresolved::IssuerMismatch),
        (attrs.replace("prod", "demo"), Unresolved::IssuerMismatch),
        (attrs.replace("pod-a", ""), Unresolved::InvalidAttribute),
        (
            attrs.replace(r#""stringValue":"pod-a""#, r#""intValue":"1""#),
            Unresolved::InvalidAttribute,
        ),
        (attrs.replace("pod-a", "pod-b"), Unresolved::PodUidConflict),
        (
            attrs.replace("checkout-pod", "checkout-canary"),
            Unresolved::PodNameConflict,
        ),
        (
            attrs.replace("192.0.2.8", "192.0.2.9"),
            Unresolved::PodIpConflict,
        ),
        (
            format!(r#"{attrs},{{"key":"k8s.pod.uid","value":{{"stringValue":"pod-b"}}}}"#),
            Unresolved::DuplicateAttribute,
        ),
        (
            format!(r#"{{"key":"k8s_pod_uid","value":{{"stringValue":"pod-b"}}}},{attrs}"#),
            Unresolved::DuplicateAttribute,
        ),
        (
            format!(r#"{attrs},{{"key":"k8s.node.uid","value":{{"stringValue":"node-b"}}}}"#),
            Unresolved::OwnerConflict,
        ),
    ] {
        let request = decode(&gauge(&bad, ONE));
        let rows = index.resolve(OWNER.scope, &request, BYTES).unwrap();
        assert_eq!(rows[0].placement, Err(reason), "{bad}");
    }
}

#[test]
fn point_attributes_can_veto_but_never_supply_the_resource_uid() {
    let points = r#"
        {"timeUnixNano":"19000000","asInt":"1","attributes":[
            {"key":"k8s.pod.uid","value":{"stringValue":"pod-b"}}]},
        {"timeUnixNano":"19000000","asInt":"2","attributes":[
            {"key":"pod_uid","value":{"stringValue":"pod-b"}}]},
        {"timeUnixNano":"19000000","asInt":"3","attributes":[
            {"key":"namespace","value":{"stringValue":"other"}}]},
        {"timeUnixNano":"19000000","asInt":"4","attributes":[
            {"key":"k8s.pod.uid","value":{"stringValue":"pod-a"}}]}"#;
    let resource = gauge(ANCHOR, points);
    let missing = gauge(&ANCHOR.replace("k8s.pod.uid", "instance"), points);
    let request = decode(&format!("{resource},{missing}"));
    let rows = history().resolve(OWNER.scope, &request, BYTES).unwrap();
    assert_eq!(rows.len(), 8);
    assert_eq!(rows[0].placement, Err(Unresolved::PodUidConflict));
    assert_eq!(rows[1].placement, Err(Unresolved::PodUidConflict));
    assert_eq!(rows[2].placement, Err(Unresolved::IssuerMismatch));
    assert_eq!(rows[3].placement, Ok(&OLD));
    assert!(rows[4..]
        .iter()
        .all(|r| r.placement == Err(Unresolved::MissingPodUid)));
}

#[test]
fn all_metric_kinds_use_their_own_observation_and_keep_history_gaps() {
    let resource = r#"{"resource":{"attributes":[ATTRS]},"scopeMetrics":[
      {"metrics":[{"name":"empty"},{"name":"calls","sum":{"aggregationTemporality":2,
        "dataPoints":[{"timeUnixNano":"19000000","asInt":"1"}]}}]},
      {"metrics":[
        {"name":"delay","histogram":{"aggregationTemporality":2,"dataPoints":[{"timeUnixNano":"20000000"}]}},
        {"name":"size","exponentialHistogram":{"aggregationTemporality":2,"dataPoints":[{"timeUnixNano":"30000000"}]}},
        {"name":"summary","summary":{"dataPoints":[{"timeUnixNano":"31000000"}]}}
      ]}]}"#.replace("ATTRS", ANCHOR);
    let request = decode(&resource);
    let later = PodPlacement {
        from_ms: 30,
        until_ms: None,
        instance: "192.0.2.10:8080",
        ..OLD
    };
    let records = [later, OLD];
    let index = OtlpEntityHistory::build(OWNER, &records, BYTES).unwrap();
    let rows = index.resolve(OWNER.scope, &request, BYTES).unwrap();
    assert_eq!(
        rows.iter()
            .map(|r| (r.scope_index, r.metric_index, r.placement))
            .collect::<Vec<_>>(),
        [
            (0, 1, Ok(&OLD)),
            (1, 0, Err(Unresolved::HistoryGap)),
            (1, 1, Ok(&later)),
            (1, 2, Ok(&later)),
        ]
    );
}

#[test]
fn missing_wrapped_or_stale_times_never_substitute_start_time_or_now() {
    let request = decode(&gauge(
        ANCHOR,
        r#"{"startTimeUnixNano":"19000000","asInt":"1"},
           {"timeUnixNano":"18446744073709551615","asInt":"2"},
           {"timeUnixNano":"19000000","asInt":"3","flags":1}"#,
    ));
    let rows = history().resolve(OWNER.scope, &request, BYTES).unwrap();
    assert_eq!(rows[0].placement, Err(Unresolved::MissingTime));
    assert_eq!(rows[1].placement, Err(Unresolved::TimeOutOfRange));
    assert_eq!(rows[2].placement, Err(Unresolved::NoRecordedValue));
}

#[test]
fn ambiguous_or_over_budget_history_and_partial_answers_are_refused() {
    for conflicting in [
        PodPlacement { from_ms: 19, ..NEW },
        PodPlacement {
            pod: "different",
            instance: "192.0.2.4:8080",
            ..OLD
        },
    ] {
        assert!(matches!(
            OtlpEntityHistory::build(OWNER, &[OLD, conflicting], BYTES),
            Err(EntityError::AmbiguousHistory)
        ));
    }
    assert!(matches!(
        OtlpEntityHistory::build(OWNER, HISTORY, 1),
        Err(EntityError::Budget)
    ));
    let unscoped = EntityScope {
        cluster: None,
        ..OWNER
    };
    assert!(matches!(
        OtlpEntityHistory::build(unscoped, &[], BYTES),
        Err(EntityError::InvalidInput)
    ));
    let request = decode(&gauge(ANCHOR, &format!("{ONE},{ONE}")));
    let bytes = 2 * size_of::<PointResolution<'_>>();
    let index = history();
    assert_eq!(
        index.resolve(OWNER.scope, &request, bytes - 1),
        Err(EntityError::Budget)
    );
    let complete = index.resolve(OWNER.scope, &request, bytes).unwrap();
    assert_eq!(complete.len(), 2);
    let empty = index.resolve(OWNER.scope, &decode(""), 0).unwrap();
    assert!(empty.is_empty());
}

#[test]
fn ordinary_conversion_keeps_its_labels_and_agrees_with_directory_selection() {
    // These three point labels already exist on the source. Only the resource
    // knows the UID. Both selectors can independently check this observation.
    let request = decode(&gauge(
        &format!("{ANCHOR},{ALIASES}"),
        r#"{"timeUnixNano":"19999999","asInt":"1","attributes":[
            {"key":"namespace","value":{"stringValue":"prod"}},
            {"key":"cluster","value":{"stringValue":"east"}},
            {"key":"pod","value":{"stringValue":"checkout-pod"}}]}"#,
    ));
    let view = history();
    let rows = view.resolve(OWNER.scope, &request, BYTES).unwrap();
    assert_eq!(rows[0].placement, Ok(&OLD));
    let limits = otlp::SeriesLimits {
        max_labels: 512,
        max_name_bytes: 1024,
        max_value_bytes: 16 * 1024,
    };
    let mut labels = Vec::new();
    let mut target_info = false;
    let stats = otlp::convert(&request, limits, BYTES, &mut |chunk| {
        for_each_series(chunk, &mut SeriesBuf::default(), |series| {
            if series
                .labels
                .iter()
                .any(|l| l.name == b"__name__" && l.value == b"target_info")
            {
                target_info = series
                    .labels
                    .iter()
                    .any(|l| l.name == b"k8s_pod_uid" && l.value == b"pod-a");
            } else {
                assert_eq!(series.samples[0].timestamp, 19);
                for label in &series.labels {
                    labels.push(
                        CanonicalLabel::new(
                            std::str::from_utf8(label.name).unwrap(),
                            std::str::from_utf8(label.value).unwrap(),
                        )
                        .unwrap(),
                    );
                }
            }
            Ok(())
        })
    })
    .unwrap();
    assert_eq!(stats.rejected_points, 0);
    assert!(target_info);
    assert_eq!(
        labels.iter().map(|l| l.name.as_str()).collect::<Vec<_>>(),
        ["__name__", "cluster", "instance", "job", "namespace", "pod"]
    );
    let id = SeriesId::encode(SlotId(1), 1).unwrap();
    let origin = OriginSeq::new(Epoch(1), TabletSeq(1), 0);
    let def = SeriesDef::new(OWNER.scope, id, labels, origin).unwrap();
    let mut directory = ReplicaSeriesDirectory::new(TabletId(1), SlotRange::new(0, 127).unwrap());
    directory.apply_series_def(def).unwrap();
    let selection = view
        .history()
        .select(
            &directory,
            OWNER.scope,
            ReadWatermark::new(Epoch(1), TabletSeq(1)),
            None,
            TimeRange::half_open(10, 30).unwrap(),
            EntityQuery {
                entity: Entity::Pod(OLD.pod_uid),
                metric: "load",
                labels: &[],
                max_bytes: BYTES,
            },
        )
        .unwrap();
    assert_eq!(
        selection.placement_at(id, 19),
        rows[0].placement.ok().copied()
    );
    assert_eq!(selection.placement_at(id, 20), None);
}
