// SPDX-License-Identifier: Apache-2.0

use super::*;

fn availability_args() -> Vec<String> {
    let mut a = args();
    a.insert(1, "--availability".into());
    a
}

fn summarize(input: &[Value], pods: &[u8], from: i64, until: i64) -> Value {
    let bytes = serde_json::to_vec(input).unwrap();
    let report =
        demo::availability_report(SOURCE, &bytes, pods, query(from, until), BYTES).unwrap();
    assert_eq!(report.last(), Some(&b'\n'));
    serde_json::from_slice(&report).unwrap()
}

fn backend(pod: &str, pod_uid: &str, instance: &str) -> Value {
    json!({"pod_uid": pod_uid, "pod": pod, "instance": instance})
}

fn interval(from_ms: i64, until_ms: i64) -> Value {
    json!({"from_ms": from_ms, "until_ms": until_ms, "duration_ms": until_ms.abs_diff(from_ms)})
}

fn gap(from_ms: i64, until_ms: i64) -> Value {
    json!({
        "from_ms": from_ms,
        "until_ms": until_ms,
        "duration_ms": until_ms.abs_diff(from_ms),
        "reason": "unknown_membership"
    })
}

fn two_pod_snapshots() -> Vec<u8> {
    let mut shots: Vec<Value> = serde_json::from_slice(PODS).unwrap();
    for shot in &mut shots[0..2] {
        let mut second_pod = shot["objects"][0].clone();
        second_pod["metadata"]["name"] = json!("checkout-pod-2");
        second_pod["metadata"]["uid"] = json!("pod-a2");
        second_pod["metadata"]["resourceVersion"] = json!("p-a2");
        second_pod["status"]["podIP"] = json!("192.0.2.9");
        shot["objects"].as_array_mut().unwrap().push(second_pod);

        let mut second_binding = shot["confirmed_bindings"][0].clone();
        second_binding["metadata"]["name"] = json!("checkout-pod-2");
        second_binding["metadata"]["uid"] = json!("pod-a2");
        shot["confirmed_bindings"]
            .as_array_mut()
            .unwrap()
            .push(second_binding);
    }
    serde_json::to_vec(&shots).unwrap()
}

#[test]
fn bundled_capture_covers_disconnect_relist_unready_generation_change_and_empty_window() {
    let mut out = Vec::new();
    demo::run(&availability_args(), CAPTURE, &mut out).unwrap();
    let report: Value = serde_json::from_slice(&out).unwrap();
    let pod_a = backend("checkout-pod", "pod-a", "192.0.2.8:8080");
    let pod_b = backend("checkout-pod", "pod-b", "192.0.2.8:8080");
    assert_eq!(
        report,
        json!({
            "scope": 2,
            "cluster": "east",
            "namespace": "prod",
            "vip": VIP,
            "protocol": "TCP",
            "from_ms": 8,
            "until_ms": 42,
            "window_ms": 34,
            "services": [
                {
                    "service_uid": "svc-a",
                    "service": "checkout",
                    "observed_ms": 10,
                    "ready_candidates_ms": 0,
                    "no_ready_candidates_ms": 0,
                    "longest_no_ready_candidates": null,
                    "undecidable_ms": 10,
                    "segments": [
                        {
                            "from_ms": 10,
                            "until_ms": 20,
                            "duration_ms": 10,
                            "status": "undecidable",
                            "inferred_via": "endpoint_slice",
                            "slice_uids": ["slice-a"],
                            "ready_backends": [],
                            "unready_backends": [],
                            "unknown_readiness_backends": [pod_a]
                        }
                    ],
                    "no_ready_intervals": [],
                    "undecidable_intervals": [interval(10, 20)]
                },
                {
                    "service_uid": "svc-b",
                    "service": "checkout",
                    "observed_ms": 6,
                    "ready_candidates_ms": 0,
                    "no_ready_candidates_ms": 6,
                    "longest_no_ready_candidates": interval(30, 33),
                    "undecidable_ms": 0,
                    "segments": [
                        {
                            "from_ms": 30,
                            "until_ms": 33,
                            "duration_ms": 3,
                            "status": "no_ready_candidates",
                            "inferred_via": "endpoint_slice",
                            "slice_uids": ["slice-b"],
                            "ready_backends": [],
                            "unready_backends": [pod_b],
                            "unknown_readiness_backends": []
                        },
                        {
                            "from_ms": 37,
                            "until_ms": 40,
                            "duration_ms": 3,
                            "status": "no_ready_candidates",
                            "inferred_via": "endpoint_slice",
                            "slice_uids": ["slice-b"],
                            "ready_backends": [],
                            "unready_backends": [],
                            "unknown_readiness_backends": []
                        }
                    ],
                    "no_ready_intervals": [interval(30, 33), interval(37, 40)],
                    "undecidable_intervals": []
                }
            ],
            "coverage_gaps_ms": 18,
            "longest_coverage_gap": interval(20, 30),
            "coverage_gaps": [gap(8, 10), gap(20, 30), gap(33, 37), gap(40, 42)]
        })
    );
}

#[test]
fn explicit_ready_mixed_and_contradictory_conditions_classify_conservatively() {
    let pod_a = backend("checkout-pod", "pod-a", "192.0.2.8:8080");
    let pod_a2 = backend("checkout-pod-2", "pod-a2", "192.0.2.9:8080");

    // Explicit ready: true certifies ready_candidates.
    let mut ready_cap = first();
    ready_cap["endpoint_slices"]["list"]["items"][0]["endpoints"][0]["conditions"] =
        json!({"ready": true, "serving": true, "terminating": false});
    let report = summarize(&[ready_cap], PODS, 10, 20);
    assert_eq!(report["services"][0]["ready_candidates_ms"], 10);
    assert_eq!(report["services"][0]["no_ready_candidates_ms"], 0);
    assert_eq!(report["services"][0]["undecidable_ms"], 0);
    assert_eq!(
        report["services"][0]["segments"][0]["status"],
        "ready_candidates"
    );
    assert_eq!(
        report["services"][0]["segments"][0]["ready_backends"],
        json!([pod_a])
    );

    // Explicit ready: false with serving/terminating true still proves not ready.
    let mut draining = first();
    draining["endpoint_slices"]["list"]["items"][0]["endpoints"][0]["conditions"] =
        json!({"ready": false, "serving": true, "terminating": true});
    let report = summarize(&[draining], PODS, 10, 20);
    assert_eq!(report["services"][0]["no_ready_candidates_ms"], 10);
    assert_eq!(
        report["services"][0]["longest_no_ready_candidates"],
        interval(10, 20)
    );
    assert_eq!(
        report["services"][0]["segments"][0]["unready_backends"],
        json!([pod_a])
    );

    // Contradictory flags (ready: true with terminating: true or serving: false)
    // and explicit null conditions are classified conservatively as undecidable.
    for conditions in [
        json!({"ready": true, "terminating": true}),
        json!({"ready": true, "serving": false}),
        json!({"ready": null}),
        json!({}),
        Value::Null,
    ] {
        let mut s = first();
        s["endpoint_slices"]["list"]["items"][0]["endpoints"][0]["conditions"] = conditions;
        let report = summarize(&[s], PODS, 10, 20);
        assert_eq!(report["services"][0]["ready_candidates_ms"], 0);
        assert_eq!(report["services"][0]["no_ready_candidates_ms"], 0);
        assert_eq!(report["services"][0]["undecidable_ms"], 10);
        assert_eq!(
            report["services"][0]["segments"][0]["status"],
            "undecidable"
        );
    }

    // Two-backend slice: ready + unready => ready_candidates with both sets shown.
    let two_pods = two_pod_snapshots();
    let mut mixed = first();
    mixed["endpoint_slices"]["list"]["items"][0]["endpoints"] = json!([
        {
            "addresses": ["192.0.2.8"],
            "conditions": {"ready": true},
            "targetRef": {"kind": "Pod", "namespace": "prod", "name": "checkout-pod", "uid": "pod-a"}
        },
        {
            "addresses": ["192.0.2.9"],
            "conditions": {"ready": false},
            "targetRef": {"kind": "Pod", "namespace": "prod", "name": "checkout-pod-2", "uid": "pod-a2"}
        }
    ]);
    let report = summarize(std::slice::from_ref(&mixed), &two_pods, 10, 20);
    assert_eq!(report["services"][0]["ready_candidates_ms"], 10);
    assert_eq!(report["services"][0]["no_ready_candidates_ms"], 0);
    assert_eq!(report["services"][0]["undecidable_ms"], 0);
    assert_eq!(
        report["services"][0]["segments"][0]["ready_backends"],
        json!([pod_a])
    );
    assert_eq!(
        report["services"][0]["segments"][0]["unready_backends"],
        json!([pod_a2])
    );

    // One known backend + one unknown-readiness backend => undecidable, never no_ready.
    for first_ready in [true, false] {
        let mut partial = mixed.clone();
        partial["endpoint_slices"]["list"]["items"][0]["endpoints"][0]["conditions"] =
            json!({"ready": first_ready});
        partial["endpoint_slices"]["list"]["items"][0]["endpoints"][1]
            .as_object_mut()
            .unwrap()
            .remove("conditions");
        let report = summarize(&[partial], &two_pods, 10, 20);
        assert_eq!(report["services"][0]["ready_candidates_ms"], 0);
        assert_eq!(report["services"][0]["no_ready_candidates_ms"], 0);
        assert_eq!(report["services"][0]["undecidable_ms"], 10);
        assert_eq!(
            report["services"][0]["segments"][0]["unknown_readiness_backends"],
            json!([pod_a2])
        );
    }

    // Two slices disagreeing on the same Pod's readiness => undecidable.
    let mut split = first();
    split["endpoint_slices"]["list"]["items"][0]["endpoints"][0]["conditions"] =
        json!({"ready": true});
    let mut extra = object(&split, "endpoint_slices");
    extra["metadata"]["name"] = json!("checkout-2");
    extra["metadata"]["uid"] = json!("slice-extra");
    extra["endpoints"][0]["conditions"] = json!({"ready": false});
    split["endpoint_slices"]["list"]["items"]
        .as_array_mut()
        .unwrap()
        .push(extra);
    let report = summarize(&[split], PODS, 10, 20);
    assert_eq!(report["services"][0]["undecidable_ms"], 10);
    assert_eq!(report["services"][0]["no_ready_candidates_ms"], 0);
    assert_eq!(
        report["services"][0]["segments"][0]["unknown_readiness_backends"],
        json!([pod_a])
    );
}

#[test]
fn ready_to_unready_watch_changes_track_transitions_and_longest_no_ready_without_bridging_gaps() {
    let mut s = first();
    s["endpoint_slices"]["list"]["items"][0]["endpoints"][0]["conditions"] = json!({"ready": true});
    let mut unready = object(&s, "endpoint_slices");
    unready["metadata"]["resourceVersion"] = json!("rv-unready");
    unready["endpoints"][0]["conditions"] = json!({"ready": false});
    let mut empty = unready.clone();
    empty["metadata"]["resourceVersion"] = json!("rv-empty");
    empty["endpoints"] = json!([]);

    let mut to_unready = cut(14);
    to_unready["endpoint_slices"]["events"] = json!([event("MODIFIED", &unready)]);
    let mut to_empty = cut(17);
    to_empty["endpoint_slices"]["events"] = json!([event("MODIFIED", &empty)]);
    s["watch"] = json!([cut(12), to_unready, cut(16), to_empty, cut(20)]);

    let report = summarize(&[s], PODS, 10, 20);
    assert_eq!(report["window_ms"], 10);
    assert_eq!(report["coverage_gaps_ms"], 3);
    assert_eq!(report["coverage_gaps"], json!([gap(12, 14), gap(16, 17)]));
    assert_eq!(report["longest_coverage_gap"], interval(12, 14));
    let svc = &report["services"][0];
    assert_eq!(svc["service_uid"], "svc-a");
    assert_eq!(svc["ready_candidates_ms"], 2);
    assert_eq!(svc["no_ready_candidates_ms"], 5);
    assert_eq!(svc["undecidable_ms"], 0);
    assert_eq!(svc["longest_no_ready_candidates"], interval(17, 20));
    assert_eq!(
        svc["no_ready_intervals"],
        json!([interval(14, 16), interval(17, 20)])
    );
    assert_eq!(svc["segments"][0]["status"], "ready_candidates");
    assert_eq!(svc["segments"][1]["status"], "no_ready_candidates");
    assert_eq!(svc["segments"][2]["status"], "no_ready_candidates");
}

#[test]
fn adjacent_no_ready_segments_coalesce_within_one_uid_and_stay_separate_across_uids() {
    // Insert a zero-width intermediate Pod snapshot at 15 so ServiceHistory
    // emits two adjacent segments [10, 15) and [15, 20) for the same svc-a.
    let mut shots: Vec<Value> = serde_json::from_slice(PODS).unwrap();
    let mut mid = shots[0].clone();
    mid["requested_ms"] = json!(15);
    mid["received_ms"] = json!(15);
    shots.insert(1, mid);
    let pods = serde_json::to_vec(&shots).unwrap();

    let mut pair = capture();
    pair[0]["endpoint_slices"]["list"]["items"][0]["endpoints"][0]["conditions"] =
        json!({"ready": false});
    let report = summarize(&pair, &pods, 8, 42);
    assert_eq!(report["services"].as_array().unwrap().len(), 2);

    let svc_a = &report["services"][0];
    assert_eq!(svc_a["service_uid"], "svc-a");
    assert_eq!(svc_a["no_ready_candidates_ms"], 10);
    assert_eq!(svc_a["longest_no_ready_candidates"], interval(10, 20));
    assert_eq!(svc_a["no_ready_intervals"], json!([interval(10, 20)]));
    assert_eq!(svc_a["segments"].as_array().unwrap().len(), 1);

    let svc_b = &report["services"][1];
    assert_eq!(svc_b["service_uid"], "svc-b");
    assert_eq!(svc_b["no_ready_candidates_ms"], 6);
    assert_eq!(svc_b["longest_no_ready_candidates"], interval(30, 33));
}

#[test]
fn all_unknown_window_reports_only_coverage_gaps_and_zero_services() {
    let mut empty_watch = first();
    empty_watch["watch"] = json!([]);
    let report = summarize(&[empty_watch], PODS, 10, 20);
    assert_eq!(report["window_ms"], 10);
    assert_eq!(report["services"], json!([]));
    assert_eq!(report["coverage_gaps_ms"], 10);
    assert_eq!(report["longest_coverage_gap"], interval(10, 20));
    assert_eq!(report["coverage_gaps"], json!([gap(10, 20)]));

    let outside = summarize(&capture(), PODS, 8, 10);
    assert_eq!(outside["services"], json!([]));
    assert_eq!(outside["coverage_gaps_ms"], 2);
    assert_eq!(outside["longest_coverage_gap"], interval(8, 10));
}

#[test]
fn conflicting_conditions_invalid_types_foreign_scope_budget_and_cli_fail_closed() {
    // Same (slice_uid, resourceVersion) with different conditions across a
    // fresh LIST or in an ignored tail must fail closed with AmbiguousHistory.
    let mut s0 = first();
    s0["endpoint_slices"]["list"]["items"][0]["endpoints"][0]["conditions"] =
        json!({"ready": true});
    let mut s1 = first();
    s1["requested_ms"] = json!(25);
    s1["observed_ms"] = json!(26);
    s1["watch"] = json!([]);
    s1["endpoint_slices"]["list"]["items"][0]["endpoints"][0]["conditions"] =
        json!({"ready": false});
    let conflict = serde_json::to_vec(&[s0.clone(), s1]).unwrap();
    assert_eq!(
        demo::availability_report(SOURCE, &conflict, PODS, query(10, 20), BYTES),
        Err(EntityError::AmbiguousHistory)
    );

    let mut tail_conflict = s0;
    let mut tail_slice = object(&tail_conflict, "endpoint_slices");
    tail_slice["endpoints"][0]["conditions"] = json!({"ready": false});
    let mut tail_batch = cut(25);
    tail_batch["endpoint_slices"]["events"] = json!([event("MODIFIED", &tail_slice)]);
    tail_conflict["watch"]
        .as_array_mut()
        .unwrap()
        .push(tail_batch);
    let tail_bytes = serde_json::to_vec(&[tail_conflict]).unwrap();
    assert_eq!(
        demo::availability_report(SOURCE, &tail_bytes, PODS, query(10, 20), BYTES),
        Err(EntityError::AmbiguousHistory)
    );

    // Malformed conditions type fails closed with InvalidInput.
    let mut malformed = first();
    malformed["endpoint_slices"]["list"]["items"][0]["endpoints"][0]["conditions"] =
        json!({"ready": "yes"});
    let malformed_bytes = serde_json::to_vec(&[malformed]).unwrap();
    assert_eq!(
        demo::availability_report(SOURCE, &malformed_bytes, PODS, query(10, 20), BYTES),
        Err(EntityError::InvalidInput)
    );

    // Foreign scope fails closed with ScopeMismatch.
    let mut foreign = capture();
    foreign[1]["namespace"] = json!("dev");
    let foreign_bytes = serde_json::to_vec(&foreign).unwrap();
    assert_eq!(
        demo::availability_report(SOURCE, &foreign_bytes, PODS, query(8, 42), BYTES),
        Err(EntityError::ScopeMismatch)
    );

    // Tight output budget rejects without partial output.
    let complete = demo::availability_report(SOURCE, CAPTURE, PODS, query(8, 42), BYTES).unwrap();
    assert_eq!(
        demo::availability_report(SOURCE, CAPTURE, PODS, query(8, 42), complete.len() - 1),
        Err(EntityError::Budget)
    );

    // CLI opt-in, extra/missing args, and no native free-text leakage.
    let mut out = Vec::new();
    let mut missing_enable = availability_args();
    missing_enable.remove(0);
    assert!(demo::run(&missing_enable, CAPTURE, &mut out).is_err());
    assert!(out.is_empty());

    let mut disabled = availability_args();
    disabled[0] = "--disabled".into();
    assert!(demo::run(&disabled, CAPTURE, &mut out).is_err());
    assert!(out.is_empty());

    let mut extra_arg = availability_args();
    extra_arg.push("extra".into());
    assert!(demo::run(&extra_arg, CAPTURE, &mut out).is_err());
    assert!(out.is_empty());

    let mut secret_cap = first();
    let secret = "do-not-echo-availability";
    secret_cap["services"]["list"]["items"][0]["metadata"]["annotations"] =
        json!({"token": secret});
    secret_cap["endpoint_slices"]["list"]["items"][0]["endpoints"][0]["hostname"] = json!(secret);
    secret_cap["watch"][2]["services"]["events"] =
        json!([{"type": "ERROR", "object": {"message": secret}}]);
    let input = serde_json::to_vec(std::slice::from_ref(&secret_cap)).unwrap();
    demo::run(&availability_args(), input.as_slice(), &mut out).unwrap();
    assert!(!std::str::from_utf8(&out).unwrap().contains(secret));

    out.clear();
    secret_cap["endpoint_slices"]["list"]["items"][0]["endpoints"][0]["conditions"] =
        json!({"ready": secret});
    let bad = serde_json::to_vec(&[secret_cap]).unwrap();
    let err = demo::run(&availability_args(), bad.as_slice(), &mut out).unwrap_err();
    assert!(!err.to_string().contains(secret));
    assert!(out.is_empty());
}
