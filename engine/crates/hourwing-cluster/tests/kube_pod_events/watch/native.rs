// SPDX-License-Identifier: Apache-2.0
//! Replay raw `events.k8s.io/v1` deliveries through `Capture::import_native`
//! against Watch disconnect, re-LIST, and same-name replacement fixtures.

use super::*;
use crate::demo::events::{NativeNotice, PodInput, Stamp};

fn raw_event(uid: &str, pod_uid: &str, version: &str, event_time: &str) -> Value {
    json!({
        "apiVersion": "events.k8s.io/v1",
        "kind": "Event",
        "metadata": {
            "name": format!("checkout-pod.{uid}"),
            "uid": uid,
            "namespace": "prod",
            "resourceVersion": version,
            "creationTimestamp": "1970-01-01T00:00:00Z",
            "annotations": {
                "example.hourwing.io/trace": format!("hidden-watch-annotation-{uid}")
            },
            "managedFields": [{"manager": "kubelet"}]
        },
        "reportingController": "kubernetes.io/kubelet",
        "reportingInstance": "node-a",
        "regarding": {
            "apiVersion": "v1",
            "kind": "Pod",
            "namespace": "prod",
            "name": "checkout-pod",
            "uid": pod_uid,
            "resourceVersion": "123",
            "fieldPath": "spec.containers{server}"
        },
        "related": {
            "apiVersion": "v1",
            "kind": "Node",
            "name": "worker",
            "uid": "node-a"
        },
        "type": "Warning",
        "action": "Inspect",
        "reason": "Unhealthy",
        "note": format!("private-watch-note-{uid}: internal details for checkout-pod"),
        "eventTime": event_time,
        "deprecatedSource": {},
        "deprecatedCount": 0,
        "deprecatedFirstTimestamp": null,
        "deprecatedLastTimestamp": null
    })
}

fn raw_bytes(event: &Value) -> Vec<u8> {
    serde_json::to_vec(event).unwrap()
}

fn delivery(event: &[u8], observed: Stamp, clock_error_ns: u64) -> NativeNotice<'_> {
    NativeNotice {
        owner: OWNER,
        source_id: SOURCE,
        observed,
        clock_error_ns,
        event,
    }
}

fn projected_notice(
    uid: &str,
    pod_uid: &str,
    event_ns: i64,
    observed: Stamp,
    clock_error_ns: u64,
) -> Value {
    let mut n = notice(uid, pod_uid, event_ns);
    n["event"]["metadata"]["resourceVersion"] = json!(format!("rv-{uid}"));
    n["event"]["type"] = json!("Warning");
    n["event"]["reason"] = json!("Unhealthy");
    n["observed"] = json!(observed);
    n["clock_error_ns"] = json!(clock_error_ns);
    n
}

fn import_native_watch(
    watch: &[u8],
    deliveries: &[NativeNotice<'_>],
) -> Result<Capture<'static>, ContextError> {
    Capture::import_native(OWNER, SOURCE, PodInput::Watch(watch), deliveries)
}

fn stream_failures() -> [Value; 2] {
    let mut disconnected = cut(23);
    disconnected["continuous"] = json!(false);
    let mut expired = cut(23);
    expired["events"] = json!([{"type": "ERROR", "object": {"kind": "Status", "code": 410}}]);
    [disconnected, expired]
}

fn replacement_after_break(failure: Value) -> [Value; 2] {
    let mut before_break = segment();
    let replacement_pod = before_break["watch"][2]["events"][2]["object"].clone();
    let replacement_bindings = before_break["watch"][2]["confirmed_bindings"].clone();
    let mod_pod_a = before_break["watch"][0].clone();
    let bookmark = before_break["watch"][1].clone();
    // Keep the label-only revision (16..=19), then interrupt the stream and
    // include a later cut at 27 that must be ignored until a fresh LIST.
    before_break["watch"] = json!([mod_pod_a, bookmark, failure, cut(27)]);

    let mut after_relist = segment();
    after_relist["requested_ms"] = json!(29);
    after_relist["observed_ms"] = json!(30);
    after_relist["lists"][0]["metadata"]["resourceVersion"] = json!("pods-relist");
    after_relist["lists"][0]["items"] = json!([replacement_pod]);
    after_relist["confirmed_bindings"] = replacement_bindings;
    after_relist["watch"] = json!([cut(40)]);
    [before_break, after_relist]
}

fn assert_no_private_fields(bytes: &[u8]) {
    let text = std::str::from_utf8(bytes).unwrap();
    for forbidden in [
        "private-watch-note-",
        "private-note-",
        "hidden-watch-annotation-",
        "hidden-annotation-",
        "checkout-pod",
        "192.0.2.",
        "node-a",
        "kubelet",
    ] {
        assert!(!text.contains(forbidden), "unexpected token: {forbidden}");
    }
}

#[test]
fn late_native_events_keep_original_uid_after_disconnect_relist_replacement_and_reopen() {
    let (root, mut pool, id) = setup();
    for failure in stream_failures() {
        let mut pair = replacement_after_break(failure);
        let watch_bytes = serde_json::to_vec(&pair).unwrap();
        let native = import_native_watch(&watch_bytes, demo::native_example::DELIVERIES).unwrap();
        let projected = Capture::import_watch(OWNER, SOURCE, &watch_bytes, EVENTS).unwrap();

        let bytes = native.read(OWNER, grant(), &pool, full(), MAX).unwrap();
        assert_eq!(
            bytes,
            projected.read(OWNER, grant(), &pool, full(), MAX).unwrap()
        );
        assert_no_private_fields(&bytes);

        let report: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(report["source_id"], SOURCE);
        assert_eq!(report["watermark"], json!({"epoch": 1, "committed_seq": 1}));
        assert_eq!(report["events"].as_array().unwrap().len(), 4);

        let late = event(&report, "event-a");
        assert_eq!(late["pod_uid"], "pod-a");
        assert_eq!(late["event_time"], stamp(19_123_000, 1_000));
        assert_eq!(late["clock_error_ns"], 500);
        assert_eq!(
            late["reports"],
            json!([{
                "series": null,
                "observed": [stamp(35_000_100, 1), stamp(60_000_000, 1_000_000)]
            }])
        );
        assert_eq!(
            late["attributes"],
            json!({"valid_ms": {"min_ts": 16, "max_ts": 19}, "phase": "Running"})
        );
        assert_eq!(
            late["metric_evidence"],
            json!({"status": "same_millisecond", "series_id": id, "timestamp_ms": 19})
        );

        let replacement = event(&report, "event-b");
        assert_eq!(replacement["pod_uid"], "pod-b");
        assert_eq!(replacement["event_time"], stamp(30_000_000, 1_000_000));
        assert_eq!(
            replacement["attributes"],
            json!({"valid_ms": {"min_ts": 30, "max_ts": 39}, "phase": "Running"})
        );
        assert_eq!(
            replacement["metric_evidence"],
            json!({"status": "same_millisecond", "series_id": id, "timestamp_ms": 30})
        );

        assert_eq!(status(&report, "event-gap"), "unknown_attributes");
        assert!(event(&report, "event-gap")["attributes"].is_null());
        assert_eq!(status(&report, "event-series"), "aggregate");
        assert!(event(&report, "event-series")["attributes"].is_null());

        // Delivery time (35 ms) must never select the late event.
        let receipt = TimeRange::half_open(35, 36).unwrap();
        let receipt_bytes = native.read(OWNER, grant(), &pool, receipt, MAX).unwrap();
        assert_eq!(
            receipt_bytes,
            projected.read(OWNER, grant(), &pool, receipt, MAX).unwrap()
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&receipt_bytes).unwrap()["events"],
            json!([])
        );

        // Revoking pod-a fails closed with no prefix, including on the gap window.
        let mut revoked = grant();
        revoked.timeline.allowed_pods = &["pod-b"];
        for denied_window in [full(), TimeRange::half_open(25, 26).unwrap()] {
            assert_eq!(
                native.read(OWNER, revoked, &pool, denied_window, MAX),
                Err(ContextError::Forbidden)
            );
        }
        let only_b = TimeRange::half_open(30, 31).unwrap();
        let only_b_bytes = native.read(OWNER, revoked, &pool, only_b, MAX).unwrap();
        assert_eq!(
            only_b_bytes,
            projected.read(OWNER, revoked, &pool, only_b, MAX).unwrap()
        );
        let only_b_report: Value = serde_json::from_slice(&only_b_bytes).unwrap();
        assert_eq!(only_b_report["events"].as_array().unwrap().len(), 1);
        assert_eq!(status(&only_b_report, "event-b"), "same_millisecond");

        // Re-LIST without confirmed Binding cannot certify replacement pod-b.
        pair[1]["confirmed_bindings"] = json!([]);
        let unbound_bytes = serde_json::to_vec(&pair).unwrap();
        let unbound_native =
            import_native_watch(&unbound_bytes, demo::native_example::DELIVERIES).unwrap();
        let unbound_projected =
            Capture::import_watch(OWNER, SOURCE, &unbound_bytes, EVENTS).unwrap();
        let unbound_out = unbound_native
            .read(OWNER, grant(), &pool, full(), MAX)
            .unwrap();
        assert_eq!(
            unbound_out,
            unbound_projected
                .read(OWNER, grant(), &pool, full(), MAX)
                .unwrap()
        );
        let unbound_report: Value = serde_json::from_slice(&unbound_out).unwrap();
        assert_eq!(status(&unbound_report, "event-a"), "same_millisecond");
        assert_eq!(status(&unbound_report, "event-b"), "unknown_attributes");
        assert!(event(&unbound_report, "event-b")["attributes"].is_null());
    }

    // Reopen the real local tablet after checkpointing and verify identical bytes.
    let [disconnected, _] = stream_failures();
    let pair = replacement_after_break(disconnected);
    let watch_bytes = serde_json::to_vec(&pair).unwrap();
    let expected = import_native_watch(&watch_bytes, demo::native_example::DELIVERIES)
        .unwrap()
        .read(OWNER, grant(), &pool, full(), MAX)
        .unwrap();
    assert!(!pool.sim_step_checkpoint_l0().unwrap().is_empty());
    drop(pool);
    let reopened = open(root.path()).unwrap();
    let restored = import_native_watch(&watch_bytes, demo::native_example::DELIVERIES).unwrap();
    assert_eq!(
        restored
            .read(OWNER, grant(), &reopened, full(), MAX)
            .unwrap(),
        expected
    );
}

#[test]
fn native_watch_broken_stream_keeps_gap_and_spanning_uncertainty_unresolved() {
    let (_root, pool, _) = setup();
    let late_observed = Stamp {
        unix_ns: 35_000_100,
        precision_ns: 1,
    };
    let replay_observed = Stamp {
        unix_ns: 60_000_000,
        precision_ns: 1_000_000,
    };
    let default_observed = Stamp {
        unix_ns: 70_123_456,
        precision_ns: 1,
    };

    let raw_19 = raw_bytes(&raw_event(
        "19",
        "pod-a",
        "rv-19",
        "1970-01-01T05:30:00.019000+05:30",
    ));
    let raw_19_replay = raw_bytes(&raw_event(
        "19",
        "pod-a",
        "rv-19",
        "1969-12-31T20:30:00.019000-03:30",
    ));
    let raw_20 = raw_bytes(&raw_event(
        "20",
        "pod-a",
        "rv-20",
        "1970-01-01T08:00:00.020000+08:00",
    ));
    let raw_25 = raw_bytes(&raw_event(
        "25",
        "pod-a",
        "rv-25",
        "1970-01-01T01:00:00.025000+01:00",
    ));
    let raw_30 = raw_bytes(&raw_event(
        "30",
        "pod-a",
        "rv-30",
        "1969-12-31T19:00:00.030000-05:00",
    ));
    let raw_39 = raw_bytes(&raw_event(
        "39",
        "pod-a",
        "rv-39",
        "1970-01-01T09:00:00.039000+09:00",
    ));
    let raw_40 = raw_bytes(&raw_event(
        "40",
        "pod-a",
        "rv-40",
        "1969-12-31T22:00:00.040000-02:00",
    ));
    let raw_spanning = raw_bytes(&raw_event(
        "spanning",
        "pod-a",
        "rv-spanning",
        "1970-01-01T01:00:00.025000+01:00",
    ));

    let deliveries = [
        delivery(&raw_19, late_observed, 0),
        delivery(&raw_19_replay, replay_observed, 0),
        delivery(&raw_20, default_observed, 0),
        delivery(&raw_25, default_observed, 0),
        delivery(&raw_30, default_observed, 0),
        delivery(&raw_39, default_observed, 0),
        delivery(&raw_40, default_observed, 0),
        delivery(&raw_spanning, default_observed, 6_000_000),
    ];
    let projected_notices = [
        projected_notice("19", "pod-a", 19_000_000, late_observed, 0),
        projected_notice("19", "pod-a", 19_000_000, replay_observed, 0),
        projected_notice("20", "pod-a", 20_000_000, default_observed, 0),
        projected_notice("25", "pod-a", 25_000_000, default_observed, 0),
        projected_notice("30", "pod-a", 30_000_000, default_observed, 0),
        projected_notice("39", "pod-a", 39_000_000, default_observed, 0),
        projected_notice("40", "pod-a", 40_000_000, default_observed, 0),
        projected_notice("spanning", "pod-a", 25_000_000, default_observed, 6_000_000),
    ];

    let compare = |segments: &[Value]| -> Value {
        let watch_bytes = serde_json::to_vec(segments).unwrap();
        let native = import_native_watch(&watch_bytes, &deliveries).unwrap();
        let projected = import(&watch_bytes, &projected_notices).unwrap();
        let bytes = native.read(OWNER, grant(), &pool, full(), MAX).unwrap();
        assert_eq!(
            bytes,
            projected.read(OWNER, grant(), &pool, full(), MAX).unwrap()
        );
        assert_no_private_fields(&bytes);
        serde_json::from_slice(&bytes).unwrap()
    };

    let mut first = segment();
    first["watch"] = json!([cut(41)]);
    let continuous = compare(std::slice::from_ref(&first));
    for uid in ["19", "20", "25", "30", "39", "40"] {
        assert_eq!(status(&continuous, uid), "same_millisecond");
    }
    assert_eq!(status(&continuous, "spanning"), "uncertain_time");

    let mut fresh = segment();
    fresh["requested_ms"] = json!(29);
    fresh["observed_ms"] = json!(30);
    fresh["watch"] = json!([cut(40)]);

    for failure in stream_failures() {
        first["watch"] = json!([cut(20), failure, cut(27)]);
        let mut pair = [first.clone(), fresh.clone()];
        let broken = compare(&pair);
        for uid in ["19", "30", "39"] {
            assert_eq!(status(&broken, uid), "same_millisecond");
        }
        assert_eq!(
            event(&broken, "19")["reports"][0]["observed"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        for uid in ["20", "25", "40", "spanning"] {
            assert_eq!(status(&broken, uid), "unknown_attributes");
            assert!(event(&broken, uid)["attributes"].is_null());
        }

        // Receipt window [35, 36) does not surface the late-delivered event 19.
        let watch_bytes = serde_json::to_vec(&pair).unwrap();
        let native = import_native_watch(&watch_bytes, &deliveries).unwrap();
        let receipt = TimeRange::half_open(35, 36).unwrap();
        let receipt_bytes = native.read(OWNER, grant(), &pool, receipt, MAX).unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&receipt_bytes).unwrap()["events"],
            json!([])
        );

        pair[1]["confirmed_bindings"] = json!([]);
        let unbound = compare(&pair);
        assert_eq!(status(&unbound, "19"), "same_millisecond");
        assert_eq!(status(&unbound, "30"), "unknown_attributes");
        assert_eq!(status(&unbound, "39"), "unknown_attributes");
    }
}

#[test]
fn native_watch_wrong_generation_commit_winner_and_transient_gaps_match_projection() {
    let (_root, mut pool, id) = setup();
    let observed = Stamp {
        unix_ns: 70_123_456,
        precision_ns: 1,
    };

    let raw_changed = raw_bytes(&raw_event(
        "changed",
        "pod-a",
        "rv-changed",
        "1970-01-01T02:00:00.010000+02:00",
    ));
    let raw_empty = raw_bytes(&raw_event(
        "empty",
        "pod-a",
        "rv-empty",
        "1970-01-01T04:00:00.018000+04:00",
    ));
    let raw_old = raw_bytes(&raw_event(
        "old",
        "pod-a",
        "rv-old",
        "1970-01-01T05:30:00.019000+05:30",
    ));
    let raw_future = raw_bytes(&raw_event(
        "future",
        "pod-b",
        "rv-future",
        "1969-12-31T20:30:00.019000-03:30",
    ));
    let raw_stale = raw_bytes(&raw_event(
        "stale",
        "pod-a",
        "rv-stale",
        "1969-12-31T19:00:00.030000-05:00",
    ));
    let raw_new = raw_bytes(&raw_event(
        "new",
        "pod-b",
        "rv-new",
        "1970-01-01T08:00:00.030000+08:00",
    ));
    let raw_end = raw_bytes(&raw_event(
        "end",
        "pod-b",
        "rv-end",
        "1969-12-31T22:00:00.040000-02:00",
    ));

    let deliveries = [
        delivery(&raw_changed, observed, 0),
        delivery(&raw_empty, observed, 0),
        delivery(&raw_old, observed, 0),
        delivery(&raw_future, observed, 0),
        delivery(&raw_stale, observed, 0),
        delivery(&raw_new, observed, 0),
        delivery(&raw_end, observed, 0),
    ];
    let projected_notices = [
        projected_notice("changed", "pod-a", 10_000_000, observed, 0),
        projected_notice("empty", "pod-a", 18_000_000, observed, 0),
        projected_notice("old", "pod-a", 19_000_000, observed, 0),
        projected_notice("future", "pod-b", 19_000_000, observed, 0),
        projected_notice("stale", "pod-a", 30_000_000, observed, 0),
        projected_notice("new", "pod-b", 30_000_000, observed, 0),
        projected_notice("end", "pod-b", 40_000_000, observed, 0),
    ];

    let [_, expired] = stream_failures();
    let pair = replacement_after_break(expired);
    let watch_bytes = serde_json::to_vec(&pair).unwrap();
    let native = import_native_watch(&watch_bytes, &deliveries).unwrap();
    let projected = import(&watch_bytes, &projected_notices).unwrap();

    let before_bytes = native.read(OWNER, grant(), &pool, full(), MAX).unwrap();
    assert_eq!(
        before_bytes,
        projected.read(OWNER, grant(), &pool, full(), MAX).unwrap()
    );
    assert_no_private_fields(&before_bytes);
    let before: Value = serde_json::from_slice(&before_bytes).unwrap();
    for uid in ["changed", "future", "stale", "end"] {
        assert_eq!(status(&before, uid), "unknown_attributes");
        assert!(event(&before, uid)["attributes"].is_null());
    }
    assert_eq!(status(&before, "empty"), "no_sample");
    assert_eq!(event(&before, "empty")["attributes"]["phase"], "Running");
    assert_eq!(status(&before, "old"), "same_millisecond");
    assert_eq!(status(&before, "new"), "same_millisecond");

    // Uncommitted writes are invisible; advancing committed_seq updates the exact bucket.
    let stale_nan = f64::from_bits(hourwing_promql::STALE_NAN);
    let seq = submit(&mut pool, vec![], &[(id, 18, 0.0), (id, 19, stale_nan)]).unwrap();
    assert_eq!(
        native.read(OWNER, grant(), &pool, full(), MAX).unwrap(),
        before_bytes
    );
    pool.advance_committed_seq(TABLET, Epoch::FIRST, seq)
        .unwrap();
    let after_bytes = native.read(OWNER, grant(), &pool, full(), MAX).unwrap();
    assert_eq!(
        after_bytes,
        projected.read(OWNER, grant(), &pool, full(), MAX).unwrap()
    );
    let after: Value = serde_json::from_slice(&after_bytes).unwrap();
    assert_eq!(after["watermark"]["committed_seq"], json!(seq));
    assert_eq!(status(&after, "empty"), "same_millisecond");
    assert_eq!(
        event(&after, "empty")["metric_evidence"]["timestamp_ms"],
        18
    );
    assert_eq!(status(&after, "old"), "no_sample");
    assert!(!event(&after, "old")["attributes"].is_null());

    // Restored phase (Running -> Pending -> Running) and transient IP reuse leave a gap.
    let (_root2, fresh_pool, _) = setup();
    let gap_raw = [
        raw_bytes(&raw_event(
            "before",
            "pod-a",
            "rv-before",
            "1970-01-01T05:30:00.019000+05:30",
        )),
        raw_bytes(&raw_event(
            "during",
            "pod-a",
            "rv-during",
            "1970-01-01T01:00:00.025000+01:00",
        )),
        raw_bytes(&raw_event(
            "after",
            "pod-a",
            "rv-after",
            "1969-12-31T19:00:00.030000-05:00",
        )),
    ];
    let gap_deliveries = [
        delivery(&gap_raw[0], observed, 0),
        delivery(&gap_raw[1], observed, 0),
        delivery(&gap_raw[2], observed, 0),
    ];
    let gap_projected = [
        projected_notice("before", "pod-a", 19_000_000, observed, 0),
        projected_notice("during", "pod-a", 25_000_000, observed, 0),
        projected_notice("after", "pod-a", 30_000_000, observed, 0),
    ];

    let mut s = segment();
    let back = s["watch"][0]["events"][0].take();
    let mut away = back.clone();
    away["object"]["metadata"]["resourceVersion"] = json!("intermediate");
    away["object"]["status"]["phase"] = json!("Pending");
    let mut other = s["watch"][2]["events"][2]["object"].take();
    other["metadata"]["name"] = json!("another-pod");
    for changes in [
        json!([away, back]),
        json!([{"type": "ADDED", "object": other}, {"type": "DELETED", "object": other}]),
    ] {
        s["watch"] = json!([cut(20), cut(28), cut(40)]);
        s["watch"][1]["events"] = changes;
        let data = serde_json::to_vec(std::slice::from_ref(&s)).unwrap();
        let native_gap = import_native_watch(&data, &gap_deliveries).unwrap();
        let proj_gap = import(&data, &gap_projected).unwrap();
        let bytes = native_gap
            .read(OWNER, grant(), &fresh_pool, full(), MAX)
            .unwrap();
        assert_eq!(
            bytes,
            proj_gap
                .read(OWNER, grant(), &fresh_pool, full(), MAX)
                .unwrap()
        );
        assert_no_private_fields(&bytes);
        let report: Value = serde_json::from_slice(&bytes).unwrap();
        for uid in ["before", "after"] {
            assert_eq!(status(&report, uid), "same_millisecond");
            assert_eq!(event(&report, uid)["attributes"]["phase"], "Running");
        }
        assert_eq!(status(&report, "during"), "unknown_attributes");
        assert!(event(&report, "during")["attributes"].is_null());
    }
}

#[test]
fn native_watch_clock_uncertainty_partial_window_and_series_match_projection() {
    let (_root, pool, _) = setup();
    let observed = Stamp {
        unix_ns: 70_123_456,
        precision_ns: 1,
    };

    let raw_inside = raw_bytes(&raw_event(
        "inside",
        "pod-a",
        "rv-inside",
        "1970-01-01T02:00:00.018999+02:00",
    ));
    let raw_across = raw_bytes(&raw_event(
        "across",
        "pod-a",
        "rv-across",
        "1969-12-31T20:00:00.019999-04:00",
    ));
    let raw_first = raw_bytes(&raw_event(
        "summary",
        "pod-a",
        "rv-summary",
        "1970-01-01T05:30:00.019000+05:30",
    ));
    let mut update_obj = raw_event(
        "summary",
        "pod-a",
        "new-version",
        "1969-12-31T20:30:00.019000-03:30",
    );
    update_obj["series"] = json!({
        "count": 2,
        "lastObservedTime": "1970-01-01T08:00:00.019010+08:00"
    });
    let raw_update = raw_bytes(&update_obj);

    let deliveries = [
        delivery(&raw_inside, observed, 1),
        delivery(&raw_across, observed, 1),
        delivery(&raw_update, observed, 0),
        delivery(&raw_first, observed, 0),
        delivery(&raw_update, observed, 0),
    ];

    let p_inside = projected_notice("inside", "pod-a", 18_999_000, observed, 1);
    let p_across = projected_notice("across", "pod-a", 19_999_000, observed, 1);
    let p_first = projected_notice("summary", "pod-a", 19_000_000, observed, 0);
    let mut p_update = p_first.clone();
    p_update["event"]["metadata"]["resourceVersion"] = json!("new-version");
    p_update["event"]["series"] = json!({
        "count": 2,
        "lastObservedTime": stamp(19_010_000, 1_000)
    });
    let projected_notices = [p_inside, p_across, p_update.clone(), p_first, p_update];

    let [disconnected, _] = stream_failures();
    let pair = replacement_after_break(disconnected);
    let relist_watch = serde_json::to_vec(&pair).unwrap();
    for watch_bytes in [WATCH, relist_watch.as_slice()] {
        let native = import_native_watch(watch_bytes, &deliveries).unwrap();
        let projected = import(watch_bytes, &projected_notices).unwrap();

        let bytes = native.read(OWNER, grant(), &pool, full(), MAX).unwrap();
        assert_eq!(
            bytes,
            projected.read(OWNER, grant(), &pool, full(), MAX).unwrap()
        );
        assert_no_private_fields(&bytes);
        let report: Value = serde_json::from_slice(&bytes).unwrap();
        assert!(report["watermark"].is_null());
        assert_eq!(status(&report, "inside"), "uncertain_time");
        assert_eq!(event(&report, "inside")["attributes"]["phase"], "Running");
        assert_eq!(status(&report, "across"), "unknown_attributes");
        assert!(event(&report, "across")["attributes"].is_null());
        assert_eq!(
            event(&report, "across")["possible_ms"],
            json!({"min_ts": 19, "max_ts": 20})
        );
        assert_eq!(status(&report, "summary"), "aggregate");
        let reports = event(&report, "summary")["reports"].as_array().unwrap();
        assert_eq!(reports.len(), 2);
        assert_eq!(reports[0]["observed"].as_array().unwrap().len(), 2);

        let narrow = TimeRange::half_open(19, 20).unwrap();
        let partial_bytes = native.read(OWNER, grant(), &pool, narrow, MAX).unwrap();
        assert_eq!(
            partial_bytes,
            projected.read(OWNER, grant(), &pool, narrow, MAX).unwrap()
        );
        let partial: Value = serde_json::from_slice(&partial_bytes).unwrap();
        assert_eq!(status(&partial, "inside"), "partial_window");
        assert_eq!(status(&partial, "across"), "partial_window");

        let mut restricted = grant();
        restricted.timeline.window = narrow;
        assert_eq!(
            native.read(OWNER, restricted, &pool, narrow, MAX),
            Err(ContextError::Forbidden)
        );
    }

    let mut conflict_obj = update_obj;
    conflict_obj["series"]["count"] = json!(3);
    let raw_conflict = raw_bytes(&conflict_obj);
    assert_eq!(
        import_native_watch(
            WATCH,
            &[
                delivery(&raw_update, observed, 0),
                delivery(&raw_conflict, observed, 0),
            ],
        )
        .err(),
        Some(ContextError::ConflictingHistory)
    );
}

#[test]
fn native_watch_rejects_revoked_foreign_invalid_and_over_budget_without_prefix() {
    let observed = Stamp {
        unix_ns: 70_123_456,
        precision_ns: 1,
    };
    let raw_live = raw_bytes(&raw_event(
        "live",
        "pod-b",
        "rv-live",
        "1969-12-31T19:00:00.030000-05:00",
    ));
    let raw_stale = raw_bytes(&raw_event(
        "stale",
        "pod-a",
        "rv-stale",
        "1970-01-01T08:00:00.030000+08:00",
    ));
    let live_d = delivery(&raw_live, observed, 0);
    let stale_d = delivery(&raw_stale, observed, 0);

    // Foreign Watch segment or mismatched issuer/owner is forbidden.
    let mut foreign = segment();
    foreign["namespace"] = json!("dev");
    let foreign_bytes = serde_json::to_vec(&[foreign]).unwrap();
    for (source, watch) in [
        (SOURCE, foreign_bytes.as_slice()),
        (0, WATCH),
        (SOURCE + 1, WATCH),
    ] {
        assert_eq!(
            Capture::import_native(OWNER, source, PodInput::Watch(watch), &[live_d]).err(),
            Some(ContextError::Forbidden)
        );
    }
    for bad_owner in [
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
            import_native_watch(
                WATCH,
                &[
                    live_d,
                    NativeNotice {
                        owner: bad_owner,
                        ..live_d
                    },
                ],
            )
            .err(),
            Some(ContextError::Forbidden)
        );
    }
    assert_eq!(
        import_native_watch(
            WATCH,
            &[
                live_d,
                NativeNotice {
                    source_id: SOURCE + 1,
                    ..live_d
                },
            ],
        )
        .err(),
        Some(ContextError::Forbidden)
    );

    // No fallback to snapshot decoding or legacy timestamps on invalid input.
    let mut bad_watch = segment();
    bad_watch["lists"][0]["items"][0]["status"]["phase"] = json!({"unknown": true});
    let bad_watch_bytes = serde_json::to_vec(&[bad_watch]).unwrap();
    for invalid in [PODS, bad_watch_bytes.as_slice()] {
        assert_eq!(
            import_native_watch(invalid, &[live_d]).err(),
            Some(ContextError::InvalidInput)
        );
    }
    for (field, value) in [
        ("eventTime", Value::Null),
        ("eventTime", json!("1970-01-01T00:00:00.019000-00:00")),
        ("deprecatedCount", json!(2)),
    ] {
        let mut bad_event = raw_event("bad", "pod-a", "rv-bad", "1970-01-01T00:00:00.019000Z");
        bad_event[field] = value;
        let bad_bytes = raw_bytes(&bad_event);
        assert_eq!(
            import_native_watch(WATCH, &[live_d, delivery(&bad_bytes, observed, 0)]).err(),
            Some(ContextError::InvalidInput)
        );
    }

    // Revocation must recheck even an expired pod-a UID with unknown_attributes.
    let (_root, pool, _) = setup();
    let [disconnected, _] = stream_failures();
    let pair = replacement_after_break(disconnected);
    let relist_bytes = serde_json::to_vec(&pair).unwrap();
    let native = import_native_watch(&relist_bytes, &[live_d, stale_d]).unwrap();
    let projected = import(
        &relist_bytes,
        &[
            projected_notice("live", "pod-b", 30_000_000, observed, 0),
            projected_notice("stale", "pod-a", 30_000_000, observed, 0),
        ],
    )
    .unwrap();
    let bytes = native.read(OWNER, grant(), &pool, full(), MAX).unwrap();
    assert_eq!(
        bytes,
        projected.read(OWNER, grant(), &pool, full(), MAX).unwrap()
    );
    let report: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(status(&report, "live"), "same_millisecond");
    assert_eq!(status(&report, "stale"), "unknown_attributes");

    let mut wrong_source = grant();
    wrong_source.source_id += 1;
    let mut empty_pods = grant();
    empty_pods.timeline.allowed_pods = &[];
    let mut revoked = grant();
    revoked.timeline.allowed_pods = &["pod-b"];
    for denied in [wrong_source, empty_pods, revoked] {
        assert_eq!(
            native.read(OWNER, denied, &pool, full(), MAX),
            Err(ContextError::Forbidden)
        );
    }
    assert_eq!(
        native.read(
            EntityScope {
                namespace: "dev",
                ..OWNER
            },
            grant(),
            &pool,
            full(),
            MAX,
        ),
        Err(ContextError::Forbidden)
    );

    // Combined Watch + raw Event input budgets and read limits fail before any prefix.
    let raw_repeat_a = raw_bytes(&raw_event(
        "repeat",
        "pod-a",
        "rv-repeat",
        "1970-01-01T05:30:00.019000+05:30",
    ));
    let raw_repeat_b = raw_bytes(&raw_event(
        "repeat",
        "pod-a",
        "rv-repeat",
        "1969-12-31T20:30:00.019000-03:30",
    ));
    let repeat_a = delivery(&raw_repeat_a, observed, 0);
    let repeat_b = delivery(&raw_repeat_b, observed, 0);
    assert_eq!(
        import_native_watch(WATCH, &[repeat_a; MAX_NOTICES + 1]).err(),
        Some(ContextError::Budget(Limit::Fanout))
    );
    let oversized_watch = vec![b' '; pod_watch::MAX_INPUT_BYTES];
    assert_eq!(
        import_native_watch(&oversized_watch, &[repeat_a]).err(),
        Some(ContextError::Budget(Limit::InputBytes))
    );
    let mut padded = raw_repeat_a.clone();
    padded.resize(MAX_EVENT_BYTES / 2, b' ');
    let padded_d = delivery(&padded, observed, 0);
    assert_eq!(
        import_native_watch(WATCH, &[padded_d; 3]).err(),
        Some(ContextError::Budget(Limit::InputBytes))
    );

    let budgeted = import_native_watch(&relist_bytes, &[repeat_a, repeat_b, live_d]).unwrap();
    check_two_event_budget(&budgeted);
}
