// SPDX-License-Identifier: Apache-2.0

use super::*;
use summary::{summarize, Mode, Query};

const QUERY: Query<'static> = Query {
    service_uid: "service-1",
    from_ms: GRANT.from_ms,
    until_ms: GRANT.until_ms,
};

fn checked_comparison(
    services: &ServiceHistory<'_>,
    pods: &PodHistory,
    input: &[u8],
    split_ms: i64,
) -> Value {
    let full = summarize(GRANT, QUERY, services, pods, input).unwrap();
    let pair = compare::compare(GRANT, QUERY, split_ms, services, pods, input).unwrap();
    let out = serde_json::to_value(pair).unwrap();
    for (field, count) in [
        ("observations_in_window", full.observations_in_window),
        ("proven_observations", full.proven_observations),
        (
            "other_service_observations",
            full.other_service_observations,
        ),
        ("direct_observations", full.direct_observations),
        (
            "candidate_only_observations",
            full.unattributed.candidate_only.observations,
        ),
        ("stale_observations", full.unattributed.stale.observations),
        (
            "unknown_observations",
            full.unattributed.unknown.observations,
        ),
    ] {
        let sum = out["before"][field].as_u64().unwrap() + out["after"][field].as_u64().unwrap();
        assert_eq!(sum, count as u64, "{field}");
    }
    let deltas = out["proven_backends"].as_array().unwrap();
    assert_eq!(deltas.len(), full.proven_backends.len());
    for (delta, backend) in deltas.iter().zip(full.proven_backends) {
        assert_eq!(delta["pod_uid"], backend.pod_uid);
        let before = delta["before_observations"].as_i64().unwrap();
        let after = delta["after_observations"].as_i64().unwrap();
        assert_eq!(before + after, backend.observations as i64);
        assert_eq!(delta["delta_observations"], after - before);
    }
    out
}

#[test]
fn fixture_at_30_counts_both_boundary_records_only_in_the_after_window() {
    let args = ["--compare", "service-1", "30"].map(String::from);
    assert_eq!(
        Mode::parse(&args, 10, 40).unwrap(),
        Mode::Compare {
            query: QUERY,
            split_ms: 30
        }
    );
    let (services, pods) = standard();
    let out = checked_comparison(&services, &pods, OBSERVATIONS, 30);
    assert_eq!(
        out,
        json!({
            "scope": 2, "cluster": "east", "namespace": "prod", "source": "export-a",
            "service_uid": "service-1", "split_ms": 30,
            "before": {
                "from_ms": 10, "until_ms": 30, "observations_in_window": 3,
                "proven_observations": 1, "candidate_only_observations": 1,
                "stale_observations": 0, "unknown_observations": 1,
                "other_service_observations": 0, "direct_observations": 0
            },
            "after": {
                "from_ms": 30, "until_ms": 40, "observations_in_window": 2,
                "proven_observations": 1, "candidate_only_observations": 0,
                "stale_observations": 1, "unknown_observations": 0,
                "other_service_observations": 0, "direct_observations": 0
            },
            "proven_backends": [
                {"pod_uid": "pod-a", "before_observations": 1, "after_observations": 0,
                 "delta_observations": -1},
                {"pod_uid": "pod-b", "before_observations": 0, "after_observations": 1,
                 "delta_observations": 1}
            ]
        })
    );
}

#[test]
fn same_uid_joins_once_and_replays_candidates_and_direct_paths_add_no_proof() {
    let (frames, shots) = with_peer();
    let (services, pods) = indexes(OWNER, &frames, &shots);
    let mut events = rows(OBSERVATIONS);
    events.truncate(2);
    let mut earlier = events[1].clone();
    earlier["event_id"] = json!("earlier");
    earlier["at_ms"] = json!(18);
    let mut direct = paired();
    direct["event_id"] = json!("direct");
    direct["service"] = Value::Null;
    events.push(earlier);
    events.push(direct);
    events.push(events[1].clone());
    events.reverse();
    let input = serde_json::to_vec(&events).unwrap();
    let out = checked_comparison(&services, &pods, &input, 19);
    assert_eq!(out["before"]["candidate_only_observations"], 1);
    assert_eq!(out["after"]["direct_observations"], 1);
    assert_eq!(
        out["proven_backends"],
        json!([{"pod_uid": "pod-a", "before_observations": 1,
                "after_observations": 1, "delta_observations": 0}])
    );
    assert!(!out.to_string().contains("pod-c"));
}

#[test]
fn reused_vip_counts_other_service_without_disclosing_its_backend() {
    let mut frames = rows(SERVICES);
    frames[1]["services"][0]["metadata"]["uid"] = json!("service-2");
    let slice = &mut frames[1]["endpoint_slices"][0]["metadata"];
    slice["uid"] = json!("slice-2");
    slice["ownerReferences"][0]["uid"] = json!("service-2");
    let (services, pods) = indexes(OWNER, &frames, &rows(PODS));
    let mut events = rows(OBSERVATIONS);
    events[3]["service"]["service_uid"] = json!("service-2");
    let input = serde_json::to_vec(&events).unwrap();
    let out = checked_comparison(&services, &pods, &input, 30);
    assert_eq!(out["after"]["other_service_observations"], 1);
    assert_eq!(out["after"]["stale_observations"], 1);
    assert_eq!(out["after"]["proven_observations"], 0);
    for hidden in ["service-2", "slice-2", "pod-b", "192.0.2.8"] {
        assert!(!out.to_string().contains(hidden));
    }
}

#[test]
fn invalid_splits_and_cross_window_conflicts_fail_the_whole_comparison() {
    let (services, pods) = standard();
    let error = |query, split, input: &[u8]| {
        compare::compare(GRANT, query, split, &services, &pods, input).unwrap_err()
    };
    for split in [i64::MIN, 10, 40, i64::MAX] {
        assert_eq!(error(QUERY, split, b"[]"), EntityError::InvalidInput);
    }
    let unauthorized = Query {
        service_uid: "service-10",
        ..QUERY
    };
    assert_eq!(error(unauthorized, 30, b"[]"), EntityError::ScopeMismatch);
    let mut events = rows(OBSERVATIONS);
    events[3]["event_id"] = events[1]["event_id"].clone();
    let conflict = serde_json::to_vec(&events).unwrap();
    assert_eq!(error(QUERY, 30, &conflict), EntityError::AmbiguousHistory);

    // Authorization covers the entire batch even outside a narrower comparison.
    let mut events = rows(OBSERVATIONS);
    events[4]["source"] = json!("foreign");
    let forbidden = serde_json::to_vec(&events).unwrap();
    let narrow = Query {
        until_ms: 30,
        ..QUERY
    };
    assert_eq!(error(narrow, 19, &forbidden), EntityError::ScopeMismatch);
    let too_many = serde_json::to_vec(&vec![events[0].clone(); history::MAX_EVENTS + 1]).unwrap();
    assert_eq!(error(QUERY, 30, &too_many), EntityError::Budget);
    let empty = checked_comparison(&services, &pods, b"[]", 30);
    assert_eq!(empty["proven_backends"], json!([]));
}

#[test]
fn comparison_requires_an_explicit_integer_split_and_preserves_old_modes() {
    assert_eq!(Mode::parse(&[], 10, 40).unwrap(), Mode::Lookup);
    let args = ["--summary", "service-1"].map(String::from);
    assert_eq!(Mode::parse(&args, 10, 40).unwrap(), Mode::Summary(QUERY));
    let sub = ["--summary", "service-1", "19", "30"].map(String::from);
    assert_eq!(
        Mode::parse(&sub, 10, 40).unwrap(),
        Mode::Summary(Query {
            from_ms: 19,
            until_ms: 30,
            ..QUERY
        })
    );
    for bad in [
        "--compare",
        "--compare service-1",
        "--compare service-1 30.5",
        "--compare service-1 30 extra",
        "--summary service-1 30",
    ] {
        let args: Vec<_> = bad.split_whitespace().map(String::from).collect();
        assert!(Mode::parse(&args, 10, 40).is_err());
    }
}
