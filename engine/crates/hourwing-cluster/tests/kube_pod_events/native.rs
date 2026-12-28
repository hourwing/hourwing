// SPDX-License-Identifier: Apache-2.0
//! Raw Event objects and independent collector receipts.

use super::demo::events::{NativeNotice, PodInput, Stamp};
use super::*;

const WATCH: &[u8] = include_bytes!("../../examples/kube_entity_watch/capture.json");
const AT: &str = "1970-01-01T00:00:00.019123Z";

fn raw(uid: &str, version: &str, time: &str) -> Value {
    json!({
        "apiVersion":"events.k8s.io/v1", "kind":"Event",
        "metadata":{
            "name":"checkout-pod.abc", "uid":uid, "namespace":"prod", "resourceVersion":version,
            "creationTimestamp":"1970-01-01T00:00:00Z", "managedFields":[{"manager":"kubelet"}]
        },
        "reportingController":"kubernetes.io/kubelet", "reportingInstance":"node-a",
        "regarding":{
            "apiVersion":"v1", "kind":"Pod", "namespace":"prod", "name":"checkout-pod",
            "uid":"pod-a", "resourceVersion":"123", "fieldPath":"spec.containers{checkout}"
        },
        "related":{"apiVersion":"v1","kind":"Node","name":"node-a","uid":"unrelated"},
        "type":"Warning", "action":"Inspect", "reason":"Unhealthy", "note":"private message",
        "eventTime":time, "deprecatedSource":{}, "deprecatedCount":0,
        "deprecatedFirstTimestamp":null, "deprecatedLastTimestamp":null
    })
}

fn bytes(event: &Value) -> Vec<u8> {
    serde_json::to_vec(event).unwrap()
}

fn delivery(
    event: &[u8],
    unix_ns: i64,
    precision_ns: u32,
    clock_error_ns: u64,
) -> NativeNotice<'_> {
    NativeNotice {
        owner: OWNER,
        source_id: SOURCE,
        observed: Stamp {
            unix_ns,
            precision_ns,
        },
        clock_error_ns,
        event,
    }
}

fn import(events: &[NativeNotice<'_>]) -> Result<Capture<'static>, ContextError> {
    Capture::import_native(OWNER, SOURCE, PodInput::Snapshots(PODS), events)
}

#[test]
fn offset_replays_and_late_events_match_the_projected_capture_byte_for_byte() {
    let mut new = raw("event-b", "b-2", "1970-01-01T00:00:00.030Z");
    new["regarding"]["uid"] = json!("pod-b");
    new["reason"] = json!("Started");
    new["type"] = json!("Normal");
    let old = raw("event-a", "z-9", "1970-01-01T05:30:00.019123+05:30");
    let replay = raw("event-a", "z-9", "1969-12-31T20:30:00.019123-03:30");
    let mut gap = raw("event-gap", "g", "1970-01-01T00:00:00.025000Z");
    gap["reason"] = json!("Killing");
    let mut series = raw("event-series", "s", "1970-01-01T00:00:00.010000Z");
    series["reason"] = json!("BackOff");
    series["series"] = json!({"count":4,"lastObservedTime":"1970-01-01T08:00:00.019000+08:00"});
    let [new, old, replay, gap, series] = [new, old, replay, gap, series].each_ref().map(bytes);
    let deliveries = [
        delivery(&new, 31_000_123, 1, 0),
        delivery(&old, 35_000_100, 1, 500),
        delivery(&replay, 60_000_000, 1_000_000, 500),
        delivery(&gap, 61_000_000, 1_000_000, 0),
        delivery(&series, 62_000_000, 1_000_000, 0),
    ];
    let (_root, pool, _) = setup();
    for (pods, projected) in [
        (
            PodInput::Snapshots(PODS),
            Capture::import(OWNER, SOURCE, PODS, EVENTS),
        ),
        (
            PodInput::Watch(WATCH),
            Capture::import_watch(OWNER, SOURCE, WATCH, EVENTS),
        ),
    ] {
        let source = Capture::import_native(OWNER, SOURCE, pods, &deliveries).unwrap();
        let data = source.read(OWNER, grant(), &pool, full(), MAX).unwrap();
        assert_eq!(
            data,
            projected
                .unwrap()
                .read(OWNER, grant(), &pool, full(), MAX)
                .unwrap()
        );
        assert!(!std::str::from_utf8(&data)
            .unwrap()
            .contains("private message"));
        let report: Value = serde_json::from_slice(&data).unwrap();
        let late = event(&report, "event-a");
        assert_eq!(late["pod_uid"], "pod-a");
        assert_eq!(late["metric_evidence"]["timestamp_ms"], 19);
        assert_eq!(late["reports"][0]["observed"].as_array().unwrap().len(), 2);
        assert_eq!(event(&report, "event-b")["pod_uid"], "pod-b");
        assert_eq!(status(&report, "event-series"), "aggregate");
        let receipt = TimeRange::half_open(35, 36).unwrap();
        let data = source.read(OWNER, grant(), &pool, receipt, MAX).unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&data).unwrap()["events"],
            json!([])
        );
        let mut revoked = grant();
        revoked.timeline.allowed_pods = &["pod-b"];
        assert_eq!(
            source.read(OWNER, revoked, &pool, full(), MAX),
            Err(ContextError::Forbidden)
        );
    }
}

#[test]
fn reused_name_and_clock_uncertainty_never_create_a_witness() {
    let wrong = bytes(&raw("wrong", "1", "1970-01-01T00:00:00.030000Z"));
    let across = bytes(&raw("across", "2", "1970-01-01T00:00:00.019999Z"));
    let wide = bytes(&raw("wide", "3", "1970-01-01T00:00:00.018999Z"));
    let source = import(&[
        delivery(&wrong, 70_000_000, 1, 0),
        delivery(&across, 70_000_000, 1, 1),
        delivery(&wide, 70_000_000, 1, 1),
    ])
    .unwrap();
    let (_root, pool, _) = setup();
    let report = read(&source, &pool);
    assert_eq!(status(&report, "wrong"), "unknown_attributes");
    assert_eq!(status(&report, "across"), "unknown_attributes");
    assert_eq!(status(&report, "wide"), "uncertain_time");
    assert!(report["watermark"].is_null());
}

#[test]
fn seconds_and_pre_epoch_microseconds_keep_their_original_width() {
    let coarse = bytes(&raw("second", "1", "1970-01-01T00:00:00Z"));
    let early = bytes(&raw("early", "2", "1970-01-01T00:59:59.999999+01:00"));
    let source = import(&[
        delivery(&coarse, 2_000_000_000, 1, 0),
        delivery(&early, 2_000_000_000, 1, 0),
    ])
    .unwrap();
    let (_root, pool, _) = setup();
    let mut policy = grant();
    policy.timeline.window = TimeRange::half_open(-1, 1000).unwrap();
    let data = source
        .read(OWNER, policy, &pool, policy.timeline.window, MAX)
        .unwrap();
    let report: Value = serde_json::from_slice(&data).unwrap();
    assert_eq!(
        event(&report, "second")["event_time"],
        stamp(0, 1_000_000_000)
    );
    assert_eq!(event(&report, "early")["event_time"], stamp(-1_000, 1_000));
    assert_eq!(
        event(&report, "early")["possible_ms"],
        json!({"min_ts":-1,"max_ts":-1})
    );
}

#[test]
fn reject_a_foreign_last_delivery_or_a_conflicting_replay() {
    let first = bytes(&raw("one", "1", AT));
    let d = delivery(&first, 60_000_000, 1, 0);
    for owner in [
        EntityScope {
            scope: ScopeId(3),
            ..OWNER
        },
        EntityScope {
            cluster: Some("west"),
            ..OWNER
        },
        EntityScope {
            namespace: "dev",
            ..OWNER
        },
    ] {
        assert_eq!(
            import(&[d, NativeNotice { owner, ..d }]).err(),
            Some(ContextError::Forbidden)
        );
    }
    assert_eq!(
        import(&[d, NativeNotice { source_id: 8, ..d }]).err(),
        Some(ContextError::Forbidden)
    );
    for key in ["metadata", "regarding"] {
        let mut other = raw("two", "2", AT);
        other[key]["namespace"] = json!("dev");
        let tail = bytes(&other);
        assert_eq!(
            import(&[d, NativeNotice { event: &tail, ..d }]).err(),
            Some(ContextError::Forbidden)
        );
    }
    let mut changed = raw("one", "1", AT);
    changed["regarding"]["uid"] = json!("pod-b");
    assert_eq!(
        import(&[d, delivery(&bytes(&changed), 61_000_000, 1, 0)]).err(),
        Some(ContextError::ConflictingHistory)
    );
}

#[test]
fn bad_tail_rejects_the_entire_batch_without_timestamp_fallback() {
    let first = bytes(&raw("one", "1", AT));
    let d = delivery(&first, 60_000_000, 1, 0);
    let reject = |tail: &[u8]| {
        assert_eq!(
            import(&[d, NativeNotice { event: tail, ..d }]).err(),
            Some(ContextError::InvalidInput)
        );
    };
    let valid = raw("two", "2", AT);
    for key in ["metadata", "regarding"] {
        let mut bad = valid.clone();
        bad[key].as_object_mut().unwrap().remove("uid");
        reject(&bytes(&bad));
    }
    let mut missing = valid.clone();
    missing.as_object_mut().unwrap().remove("eventTime");
    reject(&bytes(&missing));
    for (key, value) in [
        ("eventTime", Value::Null),
        ("eventTime", stamp(19_123_000, 1_000)),
        ("eventTime", json!("1970-01-01T00:00:00.019123")),
        ("eventTime", json!("1970-01-01T00:00:00.019123-00:00")),
        ("eventTime", json!("1970-01-01T00:00:00.019123+24:00")),
        ("eventTime", json!("1970-01-01T00:00:00.019123456Z")),
        ("eventTime", json!("1970-01-01T00:00:00.01Z")),
        ("eventTime", json!("1969-02-29T00:00:00Z")),
        ("eventTime", json!("1969-12-31T23:59:60Z")),
        ("eventTime", json!("1500-01-01T00:00:00Z")),
        ("eventTime", json!("1970-01-01T00:00:00.061000Z")),
        ("deprecatedCount", json!(2)),
        ("deprecatedLastTimestamp", json!(AT)),
        ("count", json!(5)),
        ("series", json!({"count":2})),
        ("series", json!({"lastObservedTime":AT})),
        ("series", json!([2, AT])),
        ("series", json!({"count":1,"lastObservedTime":AT})),
        (
            "series",
            json!({"count":2,"lastObservedTime":"1970-01-01T00:00:00.018Z"}),
        ),
        (
            "series",
            json!({"count":2,"lastObservedTime":"1970-01-01T00:00:00.060001Z"}),
        ),
    ] {
        let mut bad = valid.clone();
        bad[key] = value;
        reject(&bytes(&bad));
    }
    let duplicate = valid
        .to_string()
        .replacen('{', &format!(r#"{{"eventTime":"{AT}","#), 1);
    reject(duplicate.as_bytes());
    reject(&[bytes(&valid), b" null".to_vec()].concat());
}

#[test]
fn count_original_bytes_and_receipts_before_deduplication() {
    let mut event = bytes(&raw("one", "1", AT));
    let d = delivery(&event, 60_000_000, 1, 0);
    assert_eq!(
        import(&[d; MAX_NOTICES + 1]).err(),
        Some(ContextError::Budget(Limit::Fanout))
    );
    assert_eq!(
        Capture::import_native(
            OWNER,
            SOURCE,
            PodInput::Snapshots(&vec![b' '; pods::MAX_INPUT_BYTES]),
            &[d]
        )
        .err(),
        Some(ContextError::Budget(Limit::InputBytes))
    );
    event.resize(MAX_EVENT_BYTES / 2, b' ');
    let padded = delivery(&event, 60_000_000, 1, 0);
    assert!(import(&[padded, padded]).is_ok());
    assert_eq!(
        import(&[padded; 3]).err(),
        Some(ContextError::Budget(Limit::InputBytes))
    );
}
