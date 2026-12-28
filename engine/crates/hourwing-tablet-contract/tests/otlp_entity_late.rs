// SPDX-License-Identifier: Apache-2.0
//! Caller-driven rechecks on the original decoded OTLP Metrics request.

use hourwing_remote::otlp;
use hourwing_tablet_contract::series::entity::{EntityError, EntityScope, PodPlacement};
use hourwing_tablet_contract::series::otlp_entity::late::{Grace, GraceLimits, Overflow, Pending};
use hourwing_tablet_contract::series::otlp_entity::{
    OtlpEntityHistory, PointResolution, Unresolved,
};
use hourwing_tablet_contract::ScopeId;
use std::mem::size_of;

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
    pod: "checkout",
    instance: "192.0.2.8:8080",
    from_ms: 10,
    until_ms: Some(20),
};
const NEW: PodPlacement<'static> = PodPlacement {
    pod_uid: "pod-b",
    node_uid: "node-b",
    from_ms: 20,
    until_ms: None,
    ..OLD
};
const LIMITS: GraceLimits = GraceLimits {
    grace_ms: 30_000,
    max_pending_points: 16,
    max_bytes: 1 << 16,
};
const RESOURCE: &str = r#"{"resource":{"attributes":[
    {"key":"k8s.cluster.name","value":{"stringValue":"east"}},
    {"key":"k8s.namespace.name","value":{"stringValue":"prod"}},
    {"key":"k8s.pod.uid","value":{"stringValue":"pod-a"}},
    {"key":"k8s.pod.name","value":{"stringValue":"checkout"}},
    {"key":"k8s.pod.ip","value":{"stringValue":"192.0.2.8"}},
    {"key":"scope_id","value":{"intValue":"99"}}
]},"scopeMetrics":[SCOPES]}"#;
const ONE: &str = r#"{"timeUnixNano":"19999999","asInt":"1"}"#;

fn gauge(points: &str) -> String {
    RESOURCE.replace(
        "SCOPES",
        &r#"{"metrics":[{"name":"load","gauge":{"dataPoints":[POINTS]}}]}"#
            .replace("POINTS", points),
    )
}

fn decode(resources: &str) -> otlp::Request<'static> {
    let json = format!(r#"{{"resourceMetrics":[{resources}]}}"#);
    otlp::decode_json(json.as_bytes()).unwrap()
}

fn history(records: &'static [PodPlacement<'static>]) -> OtlpEntityHistory<'static> {
    OtlpEntityHistory::build(OWNER, records, LIMITS.max_bytes).unwrap()
}

#[test]
fn receipt_clock_only_bounds_rechecks_and_expiry_keeps_query_time_evidence() {
    let request = decode(&gauge(
        r#"
        {"startTimeUnixNano":"10000000","timeUnixNano":"20000000","asInt":"1"},
        {"timeUnixNano":"19999999","asInt":"2"},
        {"timeUnixNano":"9999999","asInt":"3"}"#,
    ));
    let before = history(&[]);
    let corrected = history(&[NEW, OLD]);
    let first = before
        .resolve_with_grace(OWNER, &request, 100, LIMITS)
        .unwrap();
    assert_eq!(first.initial.len(), 3);
    assert!(first
        .initial
        .iter()
        .all(|r| r.placement == Err(Unresolved::HistoryGap)));
    let mut pending = first.pending.unwrap();
    assert_eq!(pending.point_count(), 3);
    assert_eq!(pending.deadline_ms(), 30_100);
    let mut rows = Vec::new();
    assert_eq!(
        pending.recheck(OWNER, &corrected, 30_099, |row| rows.push(row)),
        Ok(Grace::Checked)
    );
    assert_eq!(
        rows,
        corrected
            .resolve(OWNER.scope, &request, LIMITS.max_bytes)
            .unwrap()
    );
    assert_eq!(
        rows.iter()
            .map(|r| (r.point_index, r.time_unix_nano, r.placement))
            .collect::<Vec<_>>(),
        [
            (0, 20_000_000, Err(Unresolved::PodUidConflict)),
            (1, 19_999_999, Ok(&OLD)),
            (2, 9_999_999, Err(Unresolved::HistoryGap)),
        ]
    );

    // The live namesake now has the same name and IP. Withdrawal of OLD
    // must revoke the previously returned match, even at the same clock tick.
    let withdrawn = history(&[NEW]);
    let mut revoked = Vec::new();
    assert_eq!(
        pending.recheck(OWNER, &withdrawn, 30_099, |row| revoked.push(row)),
        Ok(Grace::Checked)
    );
    assert_eq!(revoked.len(), 3);
    assert_eq!(revoked[1].placement, Err(Unresolved::HistoryGap));
    for now in [30_100, u64::MAX] {
        assert_eq!(
            pending.recheck(OWNER, &corrected, now, |_| panic!("expired")),
            Ok(Grace::Expired)
        );
    }
    assert_eq!(
        pending.recheck(OWNER, &corrected, 30_099, |_| panic!("rewound")),
        Err(EntityError::InvalidInput)
    );
    let mut at_query = Vec::new();
    pending
        .query(OWNER, &corrected, |row| at_query.push(row))
        .unwrap();
    assert_eq!(at_query, rows);
    assert_eq!(
        first.initial,
        before
            .resolve(OWNER.scope, &request, LIMITS.max_bytes)
            .unwrap()
    );
}

fn converted(request: &otlp::Request<'_>) -> Vec<u8> {
    let mut bytes = Vec::new();
    let limits = otlp::SeriesLimits {
        max_labels: 128,
        max_name_bytes: 1024,
        max_value_bytes: 4096,
    };
    let stats = otlp::convert(request, limits, LIMITS.max_bytes, &mut |chunk| {
        bytes.extend_from_slice(chunk);
        Ok::<_, ()>(())
    })
    .unwrap();
    assert_eq!(stats.points, 1);
    assert_eq!(stats.rejected_points, 0);
    assert!(!bytes.is_empty());
    bytes
}

#[test]
fn zero_grace_protobuf_keeps_the_original_metric_for_conversion_and_query() {
    // Gauge "up" at 10 ms. The decoder borrows strings from this wire buffer.
    let wire = *b"\x0a\x72\x0a\x52\
          \x0a\x1a\x0a\x10k8s.cluster.name\x12\x06\x0a\x04east\
          \x0a\x1c\x0a\x12k8s.namespace.name\x12\x06\x0a\x04prod\
          \x0a\x16\x0a\x0bk8s.pod.uid\x12\x07\x0a\x05pod-a\
          \x12\x1c\x12\x1a\x0a\x02up\x2a\x14\x0a\x12\
          \x19\x80\x96\x98\x00\x00\x00\x00\x00\
          \x31\x01\x00\x00\x00\x00\x00\x00\x00";
    let request = otlp::decode_protobuf(&wire).unwrap();
    let raw = converted(&request);
    let limits = GraceLimits {
        grace_ms: 0,
        ..LIMITS
    };
    let first = history(&[])
        .resolve_with_grace(OWNER, &request, u64::MAX, limits)
        .unwrap();
    assert_eq!(first.initial[0].placement, Err(Unresolved::HistoryGap));
    let mut pending = first.pending.unwrap();
    let corrected = history(&[OLD]);
    assert_eq!(
        pending.recheck(OWNER, &corrected, u64::MAX, |_| panic!("zero grace")),
        Ok(Grace::Expired)
    );
    let mut rows = Vec::new();
    pending
        .query(OWNER, &corrected, |row| rows.push(row))
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].time_unix_nano, 10_000_000);
    assert_eq!(rows[0].placement, Ok(&OLD));
    assert_eq!(converted(&request), raw);
}

#[test]
fn sparse_rechecks_keep_wire_coordinates_and_reapply_point_constraints() {
    let mixed = gauge(
        r#"
        {"timeUnixNano":"19999999","asInt":"1"},
        {"timeUnixNano":"20000000","asInt":"2"},
        {"timeUnixNano":"19999999","asInt":"3","attributes":[
            {"key":"k8s.node.uid","value":{"stringValue":"node-b"}}]},
        {"timeUnixNano":"19999999","asInt":"4","attributes":[
            {"key":"pod_uid","value":{"stringValue":"pod-b"}}]},
        {"timeUnixNano":"19999999","asInt":"5","flags":1},
        {"asInt":"6"},
        {"timeUnixNano":"19999999","asInt":"7","attributes":[
            {"key":"k8s.pod.ip","value":{"stringValue":"192.0.2.99"}}]}"#,
    );
    let known = gauge(ONE)
        .replace("pod-a", "pod-b")
        .replace("19999999", "20000000");
    let missing = gauge(ONE).replace("k8s.pod.uid", "uid");
    let more = RESOURCE.replace(
        "SCOPES",
        r#"
        {"metrics":[{"name":"empty"},{"name":"count","sum":{"dataPoints":[
            {"timeUnixNano":"10000000","asInt":"1"}]}}]},
        {"metrics":[
            {"name":"h","histogram":{"dataPoints":[{"timeUnixNano":"11000000"}]}},
            {"name":"e","exponentialHistogram":{"dataPoints":[{"timeUnixNano":"12000000"}]}},
            {"name":"s","summary":{"dataPoints":[{"timeUnixNano":"13000000"}]}}
        ]}"#,
    );
    let request = decode(&format!("{mixed},{known},{missing},{more}"));
    let limits = GraceLimits {
        max_pending_points: 7,
        ..LIMITS
    };
    let first = history(&[NEW])
        .resolve_with_grace(OWNER, &request, 70, limits)
        .unwrap();
    assert_eq!(first.initial.len(), 13);
    assert_eq!(first.initial[1].placement, Err(Unresolved::PodUidConflict));
    assert_eq!(first.initial[3].placement, Err(Unresolved::PodUidConflict));
    assert_eq!(first.initial[4].placement, Err(Unresolved::NoRecordedValue));
    assert_eq!(first.initial[5].placement, Err(Unresolved::MissingTime));
    assert_eq!(first.initial[7].placement, Ok(&NEW));
    assert_eq!(first.initial[8].placement, Err(Unresolved::MissingPodUid));
    let mut pending = first.pending.unwrap();
    assert_eq!(pending.point_count(), 7);
    drop(first.initial);
    let corrected = history(&[OLD]);
    let mut rows = Vec::new();
    assert_eq!(
        pending.recheck(OWNER, &corrected, 70, |row| rows.push(row)),
        Ok(Grace::Checked)
    );
    assert_eq!(
        rows.iter()
            .map(|r| (
                r.resource_index,
                r.scope_index,
                r.metric_index,
                r.point_index,
                r.placement
            ))
            .collect::<Vec<_>>(),
        [
            (0, 0, 0, 0, Ok(&OLD)),
            (0, 0, 0, 2, Err(Unresolved::OwnerConflict)),
            (0, 0, 0, 6, Err(Unresolved::PodIpConflict)),
            (3, 0, 1, 0, Ok(&OLD)),
            (3, 1, 0, 0, Ok(&OLD)),
            (3, 1, 1, 0, Ok(&OLD)),
            (3, 1, 2, 0, Ok(&OLD)),
        ]
    );
}

fn assert_denied(pending: &mut Pending<'_>, auth: EntityScope<'_>, view: &OtlpEntityHistory<'_>) {
    assert_eq!(
        pending.recheck(auth, view, u64::MAX, |_| panic!("foreign")),
        Err(EntityError::ScopeMismatch)
    );
    assert_eq!(
        pending.query(auth, view, |_| panic!("foreign")),
        Err(EntityError::ScopeMismatch)
    );
}

#[test]
fn every_read_requires_the_original_authorized_scope_and_issuer() {
    let request = decode(&gauge(ONE));
    let before = history(&[]);
    let after = history(&[OLD]);
    let mut pending = before
        .resolve_with_grace(OWNER, &request, 10, LIMITS)
        .unwrap()
        .pending
        .unwrap();
    assert_eq!(
        pending.recheck(OWNER, &after, 9, |_| panic!("before receipt")),
        Err(EntityError::InvalidInput)
    );
    for other in [
        EntityScope {
            scope: ScopeId(99),
            ..OWNER
        },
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
            before.resolve_with_grace(other, &request, 10, LIMITS),
            Err(EntityError::ScopeMismatch)
        ));
        let records = [PodPlacement {
            owner: other,
            ..OLD
        }];
        let foreign = OtlpEntityHistory::build(other, &records, LIMITS.max_bytes).unwrap();
        assert_denied(&mut pending, other, &after);
        assert_denied(&mut pending, OWNER, &foreign);
        assert_denied(&mut pending, other, &foreign);
    }
    // Even an unauthorized request with a later clock could not expire it.
    let mut rows = Vec::new();
    assert_eq!(
        pending.recheck(OWNER, &after, 10, |row| rows.push(row)),
        Ok(Grace::Checked)
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].placement, Ok(&OLD));
}

#[test]
fn an_initial_match_never_reappears_as_late_evidence_after_withdrawal() {
    let request = decode(&gauge(ONE));
    let limits = GraceLimits {
        max_pending_points: 0,
        max_bytes: size_of::<PointResolution<'_>>(),
        ..LIMITS
    };
    let first = history(&[OLD])
        .resolve_with_grace(OWNER, &request, 40, limits)
        .unwrap();
    assert_eq!(first.initial[0].placement, Ok(&OLD));
    let mut pending = first.pending.unwrap();
    assert_eq!(pending.point_count(), 0);
    assert_eq!(pending.retained_bytes(), 0);
    let withdrawn = history(&[]);
    assert_eq!(
        pending.recheck(OWNER, &withdrawn, 41, |_| panic!("stale")),
        Ok(Grace::Checked)
    );
    pending
        .query(OWNER, &withdrawn, |_| panic!("stale"))
        .unwrap();
    let current = withdrawn
        .resolve(OWNER.scope, &request, limits.max_bytes)
        .unwrap();
    assert_eq!(current[0].placement, Err(Unresolved::HistoryGap));
}

#[test]
fn count_bytes_and_clock_overflow_keep_the_full_first_answer_without_a_prefix() {
    let request = decode(&gauge(&format!("{ONE},{ONE}")));
    let before = history(&[]);
    let initial_bytes = 2 * size_of::<PointResolution<'_>>();
    let first = before
        .resolve_with_grace(OWNER, &request, 0, LIMITS)
        .unwrap();
    let pending = first.pending.unwrap();
    assert_eq!(pending.point_count(), 2);
    assert!(pending.retained_bytes() > 0);
    let exact = GraceLimits {
        max_pending_points: 2,
        max_bytes: initial_bytes + pending.retained_bytes(),
        ..LIMITS
    };
    let full = before
        .resolve_with_grace(OWNER, &request, u64::MAX - exact.grace_ms, exact)
        .unwrap()
        .pending
        .unwrap();
    assert_eq!(full.deadline_ms(), u64::MAX);
    assert_eq!(full.point_count(), 2);
    for (receipt, limits, reason) in [
        (
            0,
            GraceLimits {
                max_pending_points: 1,
                ..exact
            },
            Overflow::Points,
        ),
        (
            0,
            GraceLimits {
                max_bytes: exact.max_bytes - 1,
                ..exact
            },
            Overflow::Bytes,
        ),
        (u64::MAX, exact, Overflow::Deadline),
    ] {
        let answer = before
            .resolve_with_grace(OWNER, &request, receipt, limits)
            .unwrap();
        assert_eq!(answer.initial, first.initial);
        assert_eq!(answer.pending.err(), Some(reason));
    }
    let too_small = GraceLimits {
        max_bytes: initial_bytes - 1,
        ..exact
    };
    assert!(matches!(
        before.resolve_with_grace(OWNER, &request, 0, too_small),
        Err(EntityError::Budget)
    ));
    let corrected = history(&[OLD]);
    let rows = corrected
        .resolve(OWNER.scope, &request, initial_bytes)
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|row| row.placement == Ok(&OLD)));
}
