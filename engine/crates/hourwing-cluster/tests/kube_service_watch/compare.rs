// SPDX-License-Identifier: Apache-2.0

use super::*;
use demo::availability::{
    AvailabilitySegment, Interval as AvailInterval, ReadinessStatus, Report as AvailabilityReport,
    ServiceSummary,
};

fn compare_args(split: &str) -> Vec<String> {
    let mut a = args();
    a.insert(1, "--compare".into());
    a.insert(2, split.into());
    a
}

fn availability_args() -> Vec<String> {
    let mut a = args();
    a.insert(1, "--availability".into());
    a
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

fn empty_service_window() -> Value {
    json!({
        "observed_ms": 0,
        "ready_candidates_ms": 0,
        "no_ready_candidates_ms": 0,
        "longest_no_ready_candidates": null,
        "undecidable_ms": 0,
        "no_ready_intervals": [],
        "undecidable_intervals": []
    })
}

fn assert_intervals_in_bounds(intervals: &Value, from_ms: i64, until_ms: i64) {
    for item in intervals.as_array().unwrap() {
        let lo = item["from_ms"].as_i64().unwrap();
        let hi = item["until_ms"].as_i64().unwrap();
        let dur = item["duration_ms"].as_u64().unwrap();
        assert!(from_ms <= lo);
        assert!(lo < hi);
        assert!(hi <= until_ms);
        assert_eq!(dur, hi.abs_diff(lo));
    }
}

fn assert_window_matches_single(window: &Value, single: &Value) {
    assert_eq!(window["from_ms"], single["from_ms"]);
    assert_eq!(window["until_ms"], single["until_ms"]);
    assert_eq!(window["window_ms"], single["window_ms"]);
    assert_eq!(window["coverage_gaps_ms"], single["coverage_gaps_ms"]);
    assert_eq!(
        window["longest_coverage_gap"],
        single["longest_coverage_gap"]
    );
    assert_eq!(window["coverage_gaps"], single["coverage_gaps"]);

    let single_services = single["services"].as_array().unwrap();
    let observed: u64 = single_services
        .iter()
        .map(|s| s["observed_ms"].as_u64().unwrap())
        .sum();
    let ready: u64 = single_services
        .iter()
        .map(|s| s["ready_candidates_ms"].as_u64().unwrap())
        .sum();
    let no_ready: u64 = single_services
        .iter()
        .map(|s| s["no_ready_candidates_ms"].as_u64().unwrap())
        .sum();
    let undecidable: u64 = single_services
        .iter()
        .map(|s| s["undecidable_ms"].as_u64().unwrap())
        .sum();

    assert_eq!(window["observed_ms"].as_u64().unwrap(), observed);
    assert_eq!(window["ready_candidates_ms"].as_u64().unwrap(), ready);
    assert_eq!(window["no_ready_candidates_ms"].as_u64().unwrap(), no_ready);
    assert_eq!(window["undecidable_ms"].as_u64().unwrap(), undecidable);
    assert_eq!(ready + no_ready + undecidable, observed);
    assert_eq!(
        observed + window["coverage_gaps_ms"].as_u64().unwrap(),
        window["window_ms"].as_u64().unwrap()
    );
}

fn assert_service_window_matches(window: &Value, single: &Value, uid: &str, from: i64, until: i64) {
    assert_intervals_in_bounds(&window["no_ready_intervals"], from, until);
    assert_intervals_in_bounds(&window["undecidable_intervals"], from, until);
    let matched = single["services"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["service_uid"].as_str() == Some(uid));
    match matched {
        None => assert_eq!(window, &empty_service_window()),
        Some(expected) => {
            for field in [
                "observed_ms",
                "ready_candidates_ms",
                "no_ready_candidates_ms",
                "longest_no_ready_candidates",
                "undecidable_ms",
                "no_ready_intervals",
                "undecidable_intervals",
            ] {
                assert_eq!(window[field], expected[field], "{uid} {field}");
            }
        }
    }
}

fn checked_compare(input: &[Value], pods: &[u8], from: i64, split: i64, until: i64) -> Value {
    let bytes = serde_json::to_vec(input).unwrap();
    let raw = demo::compare_report(SOURCE, &bytes, pods, query(from, until), split, BYTES).unwrap();
    assert_eq!(raw.last(), Some(&b'\n'));
    let cmp: Value = serde_json::from_slice(&raw).unwrap();

    let full: Value = serde_json::from_slice(
        &demo::availability_report(SOURCE, &bytes, pods, query(from, until), BYTES).unwrap(),
    )
    .unwrap();
    let before_single: Value = serde_json::from_slice(
        &demo::availability_report(SOURCE, &bytes, pods, query(from, split), BYTES).unwrap(),
    )
    .unwrap();
    let after_single: Value = serde_json::from_slice(
        &demo::availability_report(SOURCE, &bytes, pods, query(split, until), BYTES).unwrap(),
    )
    .unwrap();

    assert_eq!(cmp["scope"], full["scope"]);
    assert_eq!(cmp["cluster"], full["cluster"]);
    assert_eq!(cmp["namespace"], full["namespace"]);
    assert_eq!(cmp["vip"], full["vip"]);
    assert_eq!(cmp["protocol"], full["protocol"]);
    assert_eq!(cmp["from_ms"], from);
    assert_eq!(cmp["split_ms"], split);
    assert_eq!(cmp["until_ms"], until);
    assert_eq!(cmp["window_ms"], full["window_ms"]);

    assert_window_matches_single(&cmp["before"], &before_single);
    assert_window_matches_single(&cmp["after"], &after_single);
    assert_eq!(
        cmp["before"]["window_ms"].as_u64().unwrap() + cmp["after"]["window_ms"].as_u64().unwrap(),
        full["window_ms"].as_u64().unwrap()
    );
    assert_eq!(
        cmp["before"]["coverage_gaps_ms"].as_u64().unwrap()
            + cmp["after"]["coverage_gaps_ms"].as_u64().unwrap(),
        full["coverage_gaps_ms"].as_u64().unwrap()
    );

    for field in [
        "observed_ms",
        "ready_candidates_ms",
        "no_ready_candidates_ms",
        "undecidable_ms",
        "coverage_gaps_ms",
    ] {
        let before_v = cmp["before"][field].as_i64().unwrap();
        let after_v = cmp["after"][field].as_i64().unwrap();
        assert_eq!(cmp["delta"][field].as_i64().unwrap(), after_v - before_v);
    }
    let before_gap = cmp["before"]["longest_coverage_gap"]["duration_ms"]
        .as_i64()
        .unwrap_or(0);
    let after_gap = cmp["after"]["longest_coverage_gap"]["duration_ms"]
        .as_i64()
        .unwrap_or(0);
    assert_eq!(
        cmp["delta"]["longest_coverage_gap_ms"].as_i64().unwrap(),
        after_gap - before_gap
    );

    let full_services = full["services"].as_array().unwrap();
    let cmp_services = cmp["services"].as_array().unwrap();
    assert_eq!(cmp_services.len(), full_services.len());
    for (svc, full_svc) in cmp_services.iter().zip(full_services) {
        let uid = full_svc["service_uid"].as_str().unwrap();
        assert_eq!(svc["service_uid"], uid);
        assert_eq!(svc["service"], full_svc["service"]);
        assert_service_window_matches(&svc["before"], &before_single, uid, from, split);
        assert_service_window_matches(&svc["after"], &after_single, uid, split, until);
        for field in [
            "observed_ms",
            "ready_candidates_ms",
            "no_ready_candidates_ms",
            "undecidable_ms",
        ] {
            let b = svc["before"][field].as_u64().unwrap();
            let a = svc["after"][field].as_u64().unwrap();
            assert_eq!(b + a, full_svc[field].as_u64().unwrap(), "{uid} {field}");
            assert_eq!(
                svc["delta"][field].as_i64().unwrap(),
                i64::try_from(a).unwrap() - i64::try_from(b).unwrap(),
                "{uid} delta {field}"
            );
        }
        let b_long = svc["before"]["longest_no_ready_candidates"]["duration_ms"]
            .as_i64()
            .unwrap_or(0);
        let a_long = svc["after"]["longest_no_ready_candidates"]["duration_ms"]
            .as_i64()
            .unwrap_or(0);
        assert_eq!(
            svc["delta"]["longest_no_ready_candidates_ms"]
                .as_i64()
                .unwrap(),
            a_long - b_long
        );
    }
    cmp
}

#[test]
fn bundled_capture_compares_uid_generation_change_and_cli_matches_api() {
    let mut out = Vec::new();
    demo::run(&compare_args("25"), CAPTURE, &mut out).unwrap();
    let report: Value = serde_json::from_slice(&out).unwrap();
    assert_eq!(report, checked_compare(&capture(), PODS, 8, 25, 42));
    assert_eq!(
        report,
        json!({
            "scope": 2,
            "cluster": "east",
            "namespace": "prod",
            "vip": VIP,
            "protocol": "TCP",
            "from_ms": 8,
            "split_ms": 25,
            "until_ms": 42,
            "window_ms": 34,
            "before": {
                "from_ms": 8,
                "until_ms": 25,
                "window_ms": 17,
                "observed_ms": 10,
                "ready_candidates_ms": 0,
                "no_ready_candidates_ms": 0,
                "undecidable_ms": 10,
                "coverage_gaps_ms": 7,
                "longest_coverage_gap": interval(20, 25),
                "coverage_gaps": [gap(8, 10), gap(20, 25)]
            },
            "after": {
                "from_ms": 25,
                "until_ms": 42,
                "window_ms": 17,
                "observed_ms": 6,
                "ready_candidates_ms": 0,
                "no_ready_candidates_ms": 6,
                "undecidable_ms": 0,
                "coverage_gaps_ms": 11,
                "longest_coverage_gap": interval(25, 30),
                "coverage_gaps": [gap(25, 30), gap(33, 37), gap(40, 42)]
            },
            "delta": {
                "observed_ms": -4,
                "ready_candidates_ms": 0,
                "no_ready_candidates_ms": 6,
                "undecidable_ms": -10,
                "coverage_gaps_ms": 4,
                "longest_coverage_gap_ms": 0
            },
            "services": [
                {
                    "service_uid": "svc-a",
                    "service": "checkout",
                    "observed_in": "before_only",
                    "before": {
                        "observed_ms": 10,
                        "ready_candidates_ms": 0,
                        "no_ready_candidates_ms": 0,
                        "longest_no_ready_candidates": null,
                        "undecidable_ms": 10,
                        "no_ready_intervals": [],
                        "undecidable_intervals": [interval(10, 20)]
                    },
                    "after": empty_service_window(),
                    "delta": {
                        "observed_ms": -10,
                        "ready_candidates_ms": 0,
                        "no_ready_candidates_ms": 0,
                        "longest_no_ready_candidates_ms": 0,
                        "undecidable_ms": -10
                    }
                },
                {
                    "service_uid": "svc-b",
                    "service": "checkout",
                    "observed_in": "after_only",
                    "before": empty_service_window(),
                    "after": {
                        "observed_ms": 6,
                        "ready_candidates_ms": 0,
                        "no_ready_candidates_ms": 6,
                        "longest_no_ready_candidates": interval(30, 33),
                        "undecidable_ms": 0,
                        "no_ready_intervals": [interval(30, 33), interval(37, 40)],
                        "undecidable_intervals": []
                    },
                    "delta": {
                        "observed_ms": 6,
                        "ready_candidates_ms": 0,
                        "no_ready_candidates_ms": 6,
                        "longest_no_ready_candidates_ms": 3,
                        "undecidable_ms": 0
                    }
                }
            ]
        })
    );

    // Splitting inside svc-b's [30, 33) no-ready interval truncates both sides
    // at 31 so [37, 40) becomes the longest continuous no-ready interval after.
    let mid_b = checked_compare(&capture(), PODS, 8, 31, 42);
    assert_eq!(mid_b["services"][0]["observed_in"], "before_only");
    let svc_b = &mid_b["services"][1];
    assert_eq!(svc_b["service_uid"], "svc-b");
    assert_eq!(svc_b["observed_in"], "both");
    assert_eq!(
        svc_b["before"]["longest_no_ready_candidates"],
        interval(30, 31)
    );
    assert_eq!(
        svc_b["after"]["longest_no_ready_candidates"],
        interval(37, 40)
    );
    assert_eq!(svc_b["delta"]["longest_no_ready_candidates_ms"], 2);
}

#[test]
fn continuous_no_ready_interval_spanning_split_truncates_longest_at_boundary() {
    let mut continuous = first();
    continuous["endpoint_slices"]["list"]["items"][0]["endpoints"][0]["conditions"] =
        json!({"ready": false});
    let report = checked_compare(std::slice::from_ref(&continuous), PODS, 10, 13, 20);
    let svc = &report["services"][0];
    assert_eq!(svc["observed_in"], "both");
    assert_eq!(
        svc["before"]["longest_no_ready_candidates"],
        interval(10, 13)
    );
    assert_eq!(
        svc["after"]["longest_no_ready_candidates"],
        interval(13, 20)
    );
    assert_eq!(svc["delta"]["longest_no_ready_candidates_ms"], 4);

    // Two no-ready intervals [10, 16) and [17, 20) separated by a 1 ms gap:
    // splitting at 12 leaves [12, 16) (4 ms) longest after; splitting at 14
    // truncates it to [14, 16) (2 ms) so [17, 20) (3 ms) wins after.
    let mut two_spans = continuous;
    let mut empty = object(&two_spans, "endpoint_slices");
    empty["metadata"]["resourceVersion"] = json!("rv-empty");
    empty["endpoints"] = json!([]);
    let mut to_empty = cut(17);
    to_empty["endpoint_slices"]["events"] = json!([event("MODIFIED", &empty)]);
    two_spans["watch"] = json!([cut(16), to_empty, cut(20)]);

    let split_12 = checked_compare(std::slice::from_ref(&two_spans), PODS, 10, 12, 20);
    assert_eq!(
        split_12["services"][0]["before"]["longest_no_ready_candidates"],
        interval(10, 12)
    );
    assert_eq!(
        split_12["services"][0]["after"]["longest_no_ready_candidates"],
        interval(12, 16)
    );

    let split_14 = checked_compare(&[two_spans], PODS, 10, 14, 20);
    assert_eq!(
        split_14["services"][0]["before"]["longest_no_ready_candidates"],
        interval(10, 14)
    );
    assert_eq!(
        split_14["services"][0]["after"]["longest_no_ready_candidates"],
        interval(17, 20)
    );
    assert_eq!(
        split_14["services"][0]["delta"]["longest_no_ready_candidates_ms"],
        -1
    );
}

#[test]
fn unknown_gap_and_undecidable_readiness_interrupt_no_ready_continuity_and_stay_separate() {
    // Watch gaps between no-ready intervals never bridge continuity.
    let mut gapped = first();
    gapped["endpoint_slices"]["list"]["items"][0]["endpoints"][0]["conditions"] =
        json!({"ready": false});
    let mut empty = object(&gapped, "endpoint_slices");
    empty["metadata"]["resourceVersion"] = json!("rv-empty");
    empty["endpoints"] = json!([]);
    let mut back_unready = object(&gapped, "endpoint_slices");
    back_unready["metadata"]["resourceVersion"] = json!("rv-back");
    let mut to_empty = cut(14);
    to_empty["endpoint_slices"]["events"] = json!([event("MODIFIED", &empty)]);
    let mut to_back = cut(17);
    to_back["endpoint_slices"]["events"] = json!([event("MODIFIED", &back_unready)]);
    gapped["watch"] = json!([cut(12), to_empty, cut(16), to_back, cut(20)]);

    let report = checked_compare(&[gapped], PODS, 10, 15, 20);
    let svc = &report["services"][0];
    assert_eq!(svc["before"]["no_ready_candidates_ms"], 3);
    assert_eq!(
        svc["before"]["no_ready_intervals"],
        json!([interval(10, 12), interval(14, 15)])
    );
    assert_eq!(
        svc["before"]["longest_no_ready_candidates"],
        interval(10, 12)
    );
    assert_eq!(report["before"]["coverage_gaps"], json!([gap(12, 14)]));
    assert_eq!(svc["after"]["no_ready_candidates_ms"], 4);
    assert_eq!(
        svc["after"]["no_ready_intervals"],
        json!([interval(15, 16), interval(17, 20)])
    );
    assert_eq!(
        svc["after"]["longest_no_ready_candidates"],
        interval(17, 20)
    );
    assert_eq!(report["after"]["coverage_gaps"], json!([gap(16, 17)]));

    // Ready -> contradictory/undecidable -> unready keeps all four buckets separate.
    let mut mixed = first();
    mixed["endpoint_slices"]["list"]["items"][0]["endpoints"][0]["conditions"] =
        json!({"ready": true});
    let mut contradictory = object(&mixed, "endpoint_slices");
    contradictory["metadata"]["resourceVersion"] = json!("rv-contradictory");
    contradictory["endpoints"][0]["conditions"] = json!({"ready": true, "terminating": true});
    let mut unready = object(&mixed, "endpoint_slices");
    unready["metadata"]["resourceVersion"] = json!("rv-unready");
    unready["endpoints"][0]["conditions"] = json!({"ready": false});
    let mut to_contradictory = cut(13);
    to_contradictory["endpoint_slices"]["events"] = json!([event("MODIFIED", &contradictory)]);
    let mut to_unready = cut(17);
    to_unready["endpoint_slices"]["events"] = json!([event("MODIFIED", &unready)]);
    mixed["watch"] = json!([cut(12), to_contradictory, cut(16), to_unready, cut(20)]);

    let mixed_report = checked_compare(&[mixed], PODS, 10, 15, 20);
    let mixed_svc = &mixed_report["services"][0];
    assert_eq!(mixed_svc["before"]["ready_candidates_ms"], 2);
    assert_eq!(mixed_svc["before"]["no_ready_candidates_ms"], 0);
    assert_eq!(mixed_svc["before"]["undecidable_ms"], 2);
    assert_eq!(mixed_report["before"]["coverage_gaps_ms"], 1);
    assert_eq!(mixed_svc["after"]["ready_candidates_ms"], 0);
    assert_eq!(mixed_svc["after"]["no_ready_candidates_ms"], 3);
    assert_eq!(mixed_svc["after"]["undecidable_ms"], 1);
    assert_eq!(mixed_report["after"]["coverage_gaps_ms"], 1);

    // Even with zero coverage gap, an undecidable segment between two no-ready
    // segments breaks no-ready continuity.
    let seg = |from_ms: i64, until_ms: i64, status| AvailabilitySegment {
        from_ms,
        until_ms,
        duration_ms: until_ms.abs_diff(from_ms),
        status,
        inferred_via: "endpoint_slice",
        slice_uids: vec!["slice-a"],
        ready_backends: Vec::new(),
        unready_backends: Vec::new(),
        unknown_readiness_backends: Vec::new(),
    };
    let iv = |from_ms: i64, until_ms: i64| AvailInterval {
        from_ms,
        until_ms,
        duration_ms: until_ms.abs_diff(from_ms),
    };
    let zero_gap = AvailabilityReport {
        scope: ScopeId(2),
        cluster: "east",
        namespace: "prod",
        vip: VIP.parse().unwrap(),
        protocol: "TCP",
        from_ms: 10,
        until_ms: 20,
        window_ms: 10,
        services: vec![ServiceSummary {
            service_uid: "svc-a",
            service: "checkout",
            observed_ms: 10,
            ready_candidates_ms: 3,
            no_ready_candidates_ms: 5,
            longest_no_ready_candidates: Some(iv(14, 17)),
            undecidable_ms: 2,
            segments: vec![
                seg(10, 12, ReadinessStatus::NoReadyCandidates),
                seg(12, 14, ReadinessStatus::Undecidable),
                seg(14, 17, ReadinessStatus::NoReadyCandidates),
                seg(17, 20, ReadinessStatus::ReadyCandidates),
            ],
            no_ready_intervals: vec![iv(10, 12), iv(14, 17)],
            undecidable_intervals: vec![iv(12, 14)],
        }],
        coverage_gaps_ms: 0,
        longest_coverage_gap: None,
        coverage_gaps: Vec::new(),
    };
    let compared = demo::compare::compare(&zero_gap, 15).unwrap();
    let svc = &compared.services[0];
    assert_eq!(svc.before.no_ready_candidates_ms, 3);
    assert_eq!(svc.before.no_ready_intervals, vec![iv(10, 12), iv(14, 15)]);
    assert_eq!(svc.before.longest_no_ready_candidates, Some(iv(10, 12)));
    assert_eq!(svc.before.undecidable_ms, 2);
    assert_eq!(svc.after.no_ready_candidates_ms, 2);
    assert_eq!(svc.after.longest_no_ready_candidates, Some(iv(15, 17)));
    assert_eq!(svc.after.ready_candidates_ms, 3);
    assert_eq!(
        demo::compare::compare(&zero_gap, 10),
        Err(EntityError::InvalidInput)
    );
    assert_eq!(
        demo::compare::compare(&zero_gap, 20),
        Err(EntityError::InvalidInput)
    );
}

#[test]
fn empty_windows_all_unknown_and_one_sided_windows_account_for_full_duration() {
    let mut empty_watch = first();
    empty_watch["watch"] = json!([]);
    let both_empty = checked_compare(&[empty_watch], PODS, 10, 14, 20);
    assert_eq!(both_empty["services"], json!([]));
    assert_eq!(both_empty["before"]["window_ms"], 4);
    assert_eq!(both_empty["before"]["coverage_gaps_ms"], 4);
    assert_eq!(
        both_empty["before"]["longest_coverage_gap"],
        interval(10, 14)
    );
    assert_eq!(both_empty["after"]["window_ms"], 6);
    assert_eq!(both_empty["after"]["coverage_gaps_ms"], 6);
    assert_eq!(
        both_empty["after"]["longest_coverage_gap"],
        interval(14, 20)
    );
    assert_eq!(both_empty["delta"]["coverage_gaps_ms"], 2);
    assert_eq!(both_empty["delta"]["longest_coverage_gap_ms"], 2);

    let before_empty = checked_compare(&capture(), PODS, 8, 10, 20);
    assert_eq!(before_empty["before"]["observed_ms"], 0);
    assert_eq!(before_empty["before"]["coverage_gaps_ms"], 2);
    assert_eq!(before_empty["after"]["observed_ms"], 10);
    assert_eq!(before_empty["after"]["coverage_gaps_ms"], 0);
    assert_eq!(before_empty["services"][0]["observed_in"], "after_only");

    let after_empty = checked_compare(&capture(), PODS, 10, 20, 25);
    assert_eq!(after_empty["before"]["observed_ms"], 10);
    assert_eq!(after_empty["before"]["coverage_gaps_ms"], 0);
    assert_eq!(after_empty["after"]["observed_ms"], 0);
    assert_eq!(after_empty["after"]["coverage_gaps_ms"], 5);
    assert_eq!(after_empty["services"][0]["observed_in"], "before_only");
}

#[test]
fn out_of_bounds_splits_fail_closed_and_cli_preserves_old_modes_and_security() {
    // Reject splits outside (from_ms, until_ms) and inverted query windows.
    for split in [i64::MIN, 7, 8, 42, 43, i64::MAX] {
        assert_eq!(
            demo::compare_report(SOURCE, CAPTURE, PODS, query(8, 42), split, BYTES),
            Err(EntityError::InvalidInput),
            "split={split}"
        );
    }
    assert_eq!(
        demo::compare_report(SOURCE, CAPTURE, PODS, query(20, 10), 15, BYTES),
        Err(EntityError::InvalidInput)
    );

    // Reject foreign scope, conflicting readiness in ignored tail, and tight budget.
    let mut foreign = capture();
    foreign[1]["namespace"] = json!("dev");
    let foreign_bytes = serde_json::to_vec(&foreign).unwrap();
    assert_eq!(
        demo::compare_report(SOURCE, &foreign_bytes, PODS, query(8, 42), 25, BYTES),
        Err(EntityError::ScopeMismatch)
    );

    let mut foreign_pods: Value = serde_json::from_slice(PODS).unwrap();
    foreign_pods[0]["cluster"] = json!("west");
    let foreign_pod_bytes = serde_json::to_vec(&foreign_pods).unwrap();
    assert_eq!(
        demo::compare_report(SOURCE, CAPTURE, &foreign_pod_bytes, query(8, 42), 25, BYTES),
        Err(EntityError::ScopeMismatch)
    );

    let mut tail_conflict = first();
    tail_conflict["endpoint_slices"]["list"]["items"][0]["endpoints"][0]["conditions"] =
        json!({"ready": true});
    let mut bad_slice = object(&tail_conflict, "endpoint_slices");
    bad_slice["endpoints"][0]["conditions"] = json!({"ready": false});
    let mut bad_batch = cut(25);
    bad_batch["endpoint_slices"]["events"] = json!([event("MODIFIED", &bad_slice)]);
    tail_conflict["watch"]
        .as_array_mut()
        .unwrap()
        .push(bad_batch);
    let tail_bytes = serde_json::to_vec(&[tail_conflict]).unwrap();
    assert_eq!(
        demo::compare_report(SOURCE, &tail_bytes, PODS, query(10, 20), 15, BYTES),
        Err(EntityError::AmbiguousHistory)
    );

    let complete = demo::compare_report(SOURCE, CAPTURE, PODS, query(8, 42), 25, BYTES).unwrap();
    assert_eq!(
        demo::compare_report(SOURCE, CAPTURE, PODS, query(8, 42), 25, complete.len() - 1),
        Err(EntityError::Budget)
    );

    // CLI opt-in, malformed/missing/extra/out-of-bounds args fail without output.
    let mut out = Vec::new();
    let mut missing_enable = compare_args("25");
    missing_enable.remove(0);
    assert!(demo::run(&missing_enable, CAPTURE, &mut out).is_err());
    assert!(out.is_empty());

    let mut disabled = compare_args("25");
    disabled[0] = "--disabled".into();
    assert!(demo::run(&disabled, CAPTURE, &mut out).is_err());
    assert!(out.is_empty());

    for bad_split in ["8", "42", "25.5", "not-an-int"] {
        assert!(demo::run(&compare_args(bad_split), CAPTURE, &mut out).is_err());
        assert!(out.is_empty());
    }

    assert!(demo::run(
        &["--enable", "--compare"].map(String::from),
        CAPTURE,
        &mut out
    )
    .is_err());
    assert!(out.is_empty());
    assert!(demo::run(
        &["--enable", "--compare", "25"].map(String::from),
        CAPTURE,
        &mut out
    )
    .is_err());
    assert!(out.is_empty());

    let mut extra = compare_args("25");
    extra.push("extra".into());
    assert!(demo::run(&extra, CAPTURE, &mut out).is_err());
    assert!(out.is_empty());

    let mut combined = compare_args("25");
    combined.insert(1, "--availability".into());
    assert!(demo::run(&combined, CAPTURE, &mut out).is_err());
    assert!(out.is_empty());

    // Old CLI modes keep working unchanged.
    demo::run(&args(), CAPTURE, &mut out).unwrap();
    assert_eq!(
        out,
        lookup(SOURCE, CAPTURE, PODS, query(8, 42), BYTES).unwrap()
    );
    out.clear();
    demo::run(&availability_args(), CAPTURE, &mut out).unwrap();
    assert_eq!(
        out,
        demo::availability_report(SOURCE, CAPTURE, PODS, query(8, 42), BYTES).unwrap()
    );

    // No native free-text leakage in output or error messages.
    out.clear();
    let mut secret_cap = first();
    let secret = "do-not-echo-compare";
    secret_cap["services"]["list"]["items"][0]["metadata"]["annotations"] =
        json!({"token": secret});
    secret_cap["endpoint_slices"]["list"]["items"][0]["endpoints"][0]["hostname"] = json!(secret);
    secret_cap["watch"][2]["services"]["events"] =
        json!([{"type": "ERROR", "object": {"message": secret}}]);
    let input = serde_json::to_vec(std::slice::from_ref(&secret_cap)).unwrap();
    demo::run(&compare_args("25"), input.as_slice(), &mut out).unwrap();
    assert!(!std::str::from_utf8(&out).unwrap().contains(secret));

    out.clear();
    secret_cap["endpoint_slices"]["list"]["items"][0]["endpoints"][0]["conditions"] =
        json!({"ready": secret});
    let bad = serde_json::to_vec(&[secret_cap]).unwrap();
    let err = demo::run(&compare_args("25"), bad.as_slice(), &mut out).unwrap_err();
    assert!(!err.to_string().contains(secret));
    assert!(out.is_empty());
}
