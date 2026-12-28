// SPDX-License-Identifier: Apache-2.0

use super::*;

const ARGS: [&str; 7] = [
    "--compare",
    "pod",
    "points.jsonl",
    "deployment-a",
    "16",
    "30",
    "40",
];

fn run(
    args: &[&str],
    directory: &[u8],
    capture: &[u8],
    raw: &str,
    limit: usize,
) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
    let args: Vec<_> = args.iter().map(|s| s.to_string()).collect();
    let (query, file) = export::Query::parse(&args)?;
    assert_eq!(file, "points.jsonl");
    export::report(
        OWNER,
        METRIC,
        query,
        directory,
        capture,
        raw.as_bytes(),
        limit,
    )
}

fn compare(args: &[&str], directory: &[u8], capture: &[u8], raw: &str) -> Value {
    let bytes = run(args, directory, capture, raw, BUDGET).unwrap();
    assert_eq!(bytes.last(), Some(&b'\n'));
    serde_json::from_slice(&bytes).unwrap()
}

fn summary(from: &str, until: &str, directory: &[u8], capture: &[u8], raw: &str) -> Value {
    let args = [
        "--summary",
        "pod",
        "points.jsonl",
        "deployment-a",
        from,
        until,
    ];
    let bytes = run(&args, directory, capture, raw, BUDGET).unwrap();
    assert_eq!(bytes.last(), Some(&b'\n'));
    serde_json::from_slice(&bytes).unwrap()
}

#[test]
fn adjacent_windows_compare_generations_boundaries_and_match_summary_partitions() {
    let report = compare(&ARGS, DIRECTORY, CAPTURE, RAW);
    assert_eq!(
        report,
        json!({
            "scope": 2, "cluster": "east", "namespace": "prod",
            "metric": METRIC, "binding": "pod", "watermark": WM,
            "deployment_uid": "deployment-a",
            "from_ms": 16, "split_ms": 30, "until_ms": 40,
            "before": {
                "from_ms": 16, "until_ms": 30,
                "points_in_window": 5, "matched_points": 2,
                "other_deployment_points": 0, "unresolved_points": 3,
                "unresolved_by_reason": {"HistoryGap": 2, "NaNOrStale": 1}
            },
            "after": {
                "from_ms": 30, "until_ms": 40,
                "points_in_window": 2, "matched_points": 2,
                "other_deployment_points": 0, "unresolved_points": 0,
                "unresolved_by_reason": {}
            },
            "delta_matched_points": 0,
            "nodes": [
                {
                    "node_uid": "node-a",
                    "before_points": 2, "after_points": 2, "delta_points": 0,
                    "observed_in": "both"
                }
            ],
            "pods": [
                {
                    "pod_uid": "pod-a", "node_uid": "node-a", "pod": "checkout-pod",
                    "before_points": 2, "after_points": 0, "delta_points": -2,
                    "observed_in": "before_only",
                    "before_first_ms": 16, "before_last_ms": 19
                },
                {
                    "pod_uid": "pod-b", "node_uid": "node-a", "pod": "checkout-pod",
                    "before_points": 0, "after_points": 2, "delta_points": 2,
                    "observed_in": "after_only",
                    "after_first_ms": 30, "after_last_ms": 39
                }
            ],
            "before_only_node_uids": [],
            "after_only_node_uids": [],
            "before_only_pod_uids": ["pod-a"],
            "after_only_pod_uids": ["pod-b"]
        })
    );

    let before_summary = summary("16", "30", DIRECTORY, CAPTURE, RAW);
    let after_summary = summary("30", "40", DIRECTORY, CAPTURE, RAW);
    let full_summary = summary("16", "40", DIRECTORY, CAPTURE, RAW);
    for (window, single) in [
        (&report["before"], &before_summary),
        (&report["after"], &after_summary),
    ] {
        for field in [
            "points_in_window",
            "matched_points",
            "other_deployment_points",
            "unresolved_by_reason",
        ] {
            assert_eq!(window[field], single[field], "{field}");
        }
    }
    assert_eq!(
        report["before"]["matched_points"].as_u64().unwrap()
            + report["after"]["matched_points"].as_u64().unwrap(),
        full_summary["matched_points"].as_u64().unwrap()
    );

    // A sample at split_ms belongs strictly to the after window, never before.
    let mut at_19 = ARGS;
    at_19[5] = "19";
    at_19[6] = "30";
    let split = compare(&at_19, DIRECTORY, CAPTURE, RAW);
    assert_eq!(split["before"]["points_in_window"], 2);
    assert_eq!(split["before"]["matched_points"], 1);
    assert_eq!(split["before"]["unresolved_points"], 1);
    assert_eq!(
        split["before"]["unresolved_by_reason"],
        json!({"NaNOrStale": 1})
    );
    assert_eq!(split["after"]["points_in_window"], 3);
    assert_eq!(split["after"]["matched_points"], 1);
    assert_eq!(split["after"]["unresolved_points"], 2);
    assert_eq!(
        split["after"]["unresolved_by_reason"],
        json!({"HistoryGap": 2})
    );
    assert_eq!(split["delta_matched_points"], 0);
    assert_eq!(split["before_only_pod_uids"], json!([]));
    assert_eq!(split["after_only_pod_uids"], json!([]));
    assert_eq!(
        split["pods"],
        json!([
            {
                "pod_uid": "pod-a", "node_uid": "node-a", "pod": "checkout-pod",
                "before_points": 1, "after_points": 1, "delta_points": 0,
                "observed_in": "both",
                "before_first_ms": 16, "before_last_ms": 16,
                "after_first_ms": 19, "after_last_ms": 19
            }
        ])
    );
}

#[test]
fn node_replacement_and_multi_series_track_single_window_nodes_and_pods() {
    let mut s = segment();
    let mut old = s["lists"][3]["items"][0].clone();
    old["apiVersion"] = json!("v1");
    old["kind"] = json!("Node");
    let mut new = old.clone();
    new["metadata"]["uid"] = json!("node-b");
    s["watch"][2]["events"].as_array_mut().unwrap().extend([
        json!({"type": "DELETED", "object": old}),
        json!({"type": "ADDED", "object": new}),
    ]);
    s["watch"][2]["confirmed_bindings"][0]["target"]["uid"] = json!("node-b");
    let capture = serde_json::to_vec(&[s]).unwrap();

    let mut dir: Value = serde_json::from_slice(DIRECTORY).unwrap();
    let mut extra = dir["series"][0].clone();
    extra["series_id"] = json!(2);
    extra["canonical_labels"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name": "pod_uid", "value": "pod-b"}));
    dir["series"].as_array_mut().unwrap().push(extra);
    let dir_bytes = serde_json::to_vec(&dir).unwrap();

    let mut row: Value = serde_json::from_str(RAW).unwrap();
    row["metric"]["pod_uid"] = json!("pod-b");
    row["timestamps"] = json!([18, 31, 35, 36]);
    row["values"] = json!([100, 200, "Infinity", null]);

    let first = compare(&ARGS, &dir_bytes, &capture, &format!("{RAW}\n{row}"));
    assert_eq!(
        first,
        compare(&ARGS, &dir_bytes, &capture, &format!("{row}\n{RAW}"))
    );
    assert_eq!(first["before"]["points_in_window"], 6);
    assert_eq!(first["before"]["matched_points"], 2);
    assert_eq!(first["before"]["unresolved_points"], 4);
    assert_eq!(
        first["before"]["unresolved_by_reason"],
        json!({"HistoryGap": 2, "NaNOrStale": 1, "PodUidConflict": 1})
    );
    assert_eq!(first["after"]["points_in_window"], 5);
    assert_eq!(first["after"]["matched_points"], 4);
    assert_eq!(first["after"]["unresolved_points"], 1);
    assert_eq!(
        first["after"]["unresolved_by_reason"],
        json!({"NaNOrStale": 1})
    );
    assert_eq!(first["delta_matched_points"], 2);
    assert_eq!(
        first["nodes"],
        json!([
            {
                "node_uid": "node-a",
                "before_points": 2, "after_points": 0, "delta_points": -2,
                "observed_in": "before_only"
            },
            {
                "node_uid": "node-b",
                "before_points": 0, "after_points": 4, "delta_points": 4,
                "observed_in": "after_only"
            }
        ])
    );
    assert_eq!(
        first["pods"],
        json!([
            {
                "pod_uid": "pod-a", "node_uid": "node-a", "pod": "checkout-pod",
                "before_points": 2, "after_points": 0, "delta_points": -2,
                "observed_in": "before_only",
                "before_first_ms": 16, "before_last_ms": 19
            },
            {
                "pod_uid": "pod-b", "node_uid": "node-b", "pod": "checkout-pod",
                "before_points": 0, "after_points": 4, "delta_points": 4,
                "observed_in": "after_only",
                "after_first_ms": 30, "after_last_ms": 39
            }
        ])
    );
    assert_eq!(first["before_only_node_uids"], json!(["node-a"]));
    assert_eq!(first["after_only_node_uids"], json!(["node-b"]));
    assert_eq!(first["before_only_pod_uids"], json!(["pod-a"]));
    assert_eq!(first["after_only_pod_uids"], json!(["pod-b"]));

    dir["series"][1]["first_origin"]["tablet_seq"] = json!(2);
    let later = serde_json::to_vec(&dir).unwrap();
    assert!(run(&ARGS, &later, &capture, &format!("{RAW}\n{row}"), BUDGET).is_err());
}

#[test]
fn same_prefix_different_deployment_uid_hides_other_deployment_details() {
    let mut s = segment();
    let mut old = s["lists"][3]["items"][0].clone();
    old["apiVersion"] = json!("v1");
    old["kind"] = json!("Node");
    let mut new = old.clone();
    new["metadata"]["uid"] = json!("node-secret");
    let mut rs = s["lists"][1]["items"][0].clone();
    rs["apiVersion"] = json!("apps/v1");
    rs["kind"] = json!("ReplicaSet");
    rs["metadata"]["resourceVersion"] = json!("moved");
    rs["metadata"]["ownerReferences"][0]["name"] = json!("canary");
    rs["metadata"]["ownerReferences"][0]["uid"] = json!("deployment-a-canary");
    s["watch"][2]["events"].as_array_mut().unwrap().extend([
        json!({"type": "DELETED", "object": old}),
        json!({"type": "ADDED", "object": new}),
        json!({"type": "MODIFIED", "object": rs}),
        json!({"type": "ADDED", "object": {
            "apiVersion": "apps/v1", "kind": "Deployment",
            "metadata": {"name": "canary", "namespace": "prod", "uid": "deployment-a-canary",
                         "resourceVersion": "new-deployment"}
        }}),
    ]);
    s["watch"][2]["confirmed_bindings"][0]["target"]["uid"] = json!("node-secret");
    let capture = serde_json::to_vec(&[s]).unwrap();

    let report = compare(&ARGS, DIRECTORY, &capture, RAW);
    assert_eq!(report["before"]["matched_points"], 2);
    assert_eq!(report["before"]["other_deployment_points"], 0);
    assert_eq!(report["after"]["matched_points"], 0);
    assert_eq!(report["after"]["other_deployment_points"], 2);
    assert_eq!(report["delta_matched_points"], -2);
    assert_eq!(report["before_only_node_uids"], json!(["node-a"]));
    assert_eq!(report["after_only_node_uids"], json!([]));
    assert_eq!(report["before_only_pod_uids"], json!(["pod-a"]));
    assert_eq!(report["after_only_pod_uids"], json!([]));
    for hidden in [
        "canary",
        "deployment-a-canary",
        "pod-b",
        "node-secret",
        ENDPOINT,
    ] {
        assert!(!report.to_string().contains(hidden), "{hidden}");
    }

    let mut args = ARGS;
    args[3] = "deployment-a-canary";
    let canary = compare(&args, DIRECTORY, &capture, RAW);
    assert_eq!(canary["before"]["matched_points"], 0);
    assert_eq!(canary["before"]["other_deployment_points"], 2);
    assert_eq!(canary["after"]["matched_points"], 2);
    assert_eq!(canary["after"]["other_deployment_points"], 0);
    assert_eq!(canary["delta_matched_points"], 2);
    assert_eq!(canary["before_only_node_uids"], json!([]));
    assert_eq!(canary["after_only_node_uids"], json!(["node-secret"]));
    assert_eq!(canary["before_only_pod_uids"], json!([]));
    assert_eq!(canary["after_only_pod_uids"], json!(["pod-b"]));
    for hidden in ["pod-a", "node-a", ENDPOINT] {
        assert!(!canary.to_string().contains(hidden), "{hidden}");
    }

    args[3] = "deployment";
    let prefix = compare(&args, DIRECTORY, &capture, RAW);
    assert_eq!(prefix["before"]["matched_points"], 0);
    assert_eq!(prefix["before"]["other_deployment_points"], 2);
    assert_eq!(prefix["after"]["matched_points"], 0);
    assert_eq!(prefix["after"]["other_deployment_points"], 2);
    assert_eq!(prefix["delta_matched_points"], 0);
    assert_eq!(prefix["nodes"], json!([]));
    assert_eq!(prefix["pods"], json!([]));
    assert_eq!(prefix["before_only_node_uids"], json!([]));
    assert_eq!(prefix["after_only_node_uids"], json!([]));
    assert_eq!(prefix["before_only_pod_uids"], json!([]));
    assert_eq!(prefix["after_only_pod_uids"], json!([]));
    for hidden in [
        "deployment-a",
        "deployment-a-canary",
        "pod-a",
        "pod-b",
        "node-a",
        "node-secret",
    ] {
        assert!(!prefix.to_string().contains(hidden), "{hidden}");
    }
}

#[test]
fn empty_windows_unconfirmed_binding_and_untrusted_identity_report_per_window() {
    let mut both_empty = ARGS;
    both_empty[4] = "21";
    both_empty[5] = "25";
    both_empty[6] = "29";
    for empty in [
        compare(&ARGS, DIRECTORY, CAPTURE, ""),
        compare(&both_empty, DIRECTORY, CAPTURE, RAW),
    ] {
        assert_eq!(empty["before"]["points_in_window"], 0);
        assert_eq!(empty["before"]["matched_points"], 0);
        assert_eq!(empty["before"]["unresolved_points"], 0);
        assert_eq!(empty["before"]["unresolved_by_reason"], json!({}));
        assert_eq!(empty["after"]["points_in_window"], 0);
        assert_eq!(empty["after"]["matched_points"], 0);
        assert_eq!(empty["after"]["unresolved_points"], 0);
        assert_eq!(empty["after"]["unresolved_by_reason"], json!({}));
        assert_eq!(empty["delta_matched_points"], 0);
        assert_eq!(empty["nodes"], json!([]));
        assert_eq!(empty["pods"], json!([]));
        assert_eq!(empty["before_only_node_uids"], json!([]));
        assert_eq!(empty["after_only_node_uids"], json!([]));
        assert_eq!(empty["before_only_pod_uids"], json!([]));
        assert_eq!(empty["after_only_pod_uids"], json!([]));
    }

    let mut before_empty = ARGS;
    before_empty[4] = "21";
    before_empty[5] = "29";
    before_empty[6] = "40";
    let only_after = compare(&before_empty, DIRECTORY, CAPTURE, RAW);
    assert_eq!(only_after["before"]["points_in_window"], 0);
    assert_eq!(only_after["after"]["points_in_window"], 3);
    assert_eq!(only_after["after"]["matched_points"], 2);
    assert_eq!(only_after["after"]["unresolved_points"], 1);
    assert_eq!(
        only_after["after"]["unresolved_by_reason"],
        json!({"HistoryGap": 1})
    );
    assert_eq!(only_after["delta_matched_points"], 2);
    assert_eq!(only_after["after_only_node_uids"], json!(["node-a"]));
    assert_eq!(only_after["after_only_pod_uids"], json!(["pod-b"]));

    let mut after_empty = ARGS;
    after_empty[4] = "16";
    after_empty[5] = "18";
    after_empty[6] = "19";
    let only_before = compare(&after_empty, DIRECTORY, CAPTURE, RAW);
    assert_eq!(only_before["before"]["points_in_window"], 2);
    assert_eq!(only_before["before"]["matched_points"], 1);
    assert_eq!(only_before["before"]["unresolved_points"], 1);
    assert_eq!(
        only_before["before"]["unresolved_by_reason"],
        json!({"NaNOrStale": 1})
    );
    assert_eq!(only_before["after"]["points_in_window"], 0);
    assert_eq!(only_before["delta_matched_points"], -1);
    assert_eq!(only_before["before_only_node_uids"], json!(["node-a"]));
    assert_eq!(only_before["before_only_pod_uids"], json!(["pod-a"]));

    let mut s = segment();
    s["watch"][2]["confirmed_bindings"][0]["target"]["uid"] = Value::Null;
    let unconfirmed = serde_json::to_vec(&[s]).unwrap();
    let gap = compare(&ARGS, DIRECTORY, &unconfirmed, RAW);
    assert_eq!(gap["before"]["matched_points"], 2);
    assert_eq!(gap["after"]["points_in_window"], 2);
    assert_eq!(gap["after"]["matched_points"], 0);
    assert_eq!(gap["after"]["unresolved_points"], 2);
    assert_eq!(
        gap["after"]["unresolved_by_reason"],
        json!({"HistoryGap": 2})
    );
    assert_eq!(gap["delta_matched_points"], -2);
    assert_eq!(gap["before_only_node_uids"], json!(["node-a"]));
    assert_eq!(gap["after_only_node_uids"], json!([]));
    assert_eq!(gap["before_only_pod_uids"], json!(["pod-a"]));
    assert_eq!(gap["after_only_pod_uids"], json!([]));

    let mut dir: Value = serde_json::from_slice(DIRECTORY).unwrap();
    let labels = &mut dir["series"][0]["canonical_labels"];
    assert_eq!(labels.as_array_mut().unwrap().pop().unwrap()["name"], "pod");
    let mut row: Value = serde_json::from_str(RAW).unwrap();
    row["metric"].as_object_mut().unwrap().remove("pod");
    let bytes = serde_json::to_vec(&dir).unwrap();
    let raw = row.to_string();
    let ordinary = compare(&ARGS, &bytes, CAPTURE, &raw);
    assert_eq!(ordinary["nodes"], json!([]));
    assert_eq!(ordinary["pods"], json!([]));
    assert_eq!(
        ordinary["before"]["unresolved_by_reason"],
        json!({"NaNOrStale": 1, "NoTrustedIdentity": 4})
    );
    assert_eq!(
        ordinary["after"]["unresolved_by_reason"],
        json!({"NoTrustedIdentity": 2})
    );
    let mut direct = ARGS;
    direct[1] = "direct-pod";
    let explicit = compare(&direct, &bytes, CAPTURE, &raw);
    let baseline = compare(&ARGS, DIRECTORY, CAPTURE, RAW);
    assert_eq!(explicit["nodes"], baseline["nodes"]);
    assert_eq!(explicit["pods"], baseline["pods"]);

    dir["series"][0]["canonical_labels"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name": "service_vip", "value": ENDPOINT}));
    row["metric"]["service_vip"] = json!(ENDPOINT);
    let vip_dir = serde_json::to_vec(&dir).unwrap();
    let vip_raw = row.to_string();
    assert!(run(&direct, &vip_dir, CAPTURE, &vip_raw, BUDGET).is_err());
}

#[test]
fn compare_validates_args_preserves_old_modes_and_rejects_bad_tail_foreign_and_budget() {
    for len in 1..ARGS.len() {
        assert!(run(&ARGS[..len], DIRECTORY, CAPTURE, RAW, BUDGET).is_err());
    }
    let mut extra = ARGS.to_vec();
    extra.push("50");
    assert!(run(&extra, DIRECTORY, CAPTURE, RAW, BUDGET).is_err());

    for (index, bad) in [
        (1, "auto"),
        (3, ""),
        (3, " "),
        (3, "deployment a"),
        (4, "30"),
        (4, "31"),
        (5, "16"),
        (5, "40"),
        (5, "41"),
        (5, "30.5"),
        (6, "30"),
        (6, "29"),
    ] {
        let mut args = ARGS;
        args[index] = bad;
        assert!(
            run(&args, DIRECTORY, CAPTURE, RAW, BUDGET).is_err(),
            "{bad}"
        );
    }

    let old_export = run(
        &["--export", "pod", ARGS[2]],
        DIRECTORY,
        CAPTURE,
        RAW,
        BUDGET,
    )
    .unwrap();
    assert_eq!(std::str::from_utf8(&old_export).unwrap().lines().count(), 9);
    let old_summary = summary("16", "40", DIRECTORY, CAPTURE, RAW);
    assert_eq!(old_summary["matched_points"], 4);

    let mut dir: Value = serde_json::from_slice(DIRECTORY).unwrap();
    dir["series"][0]["scope_id"] = json!(3);
    let foreign_dir = serde_json::to_vec(&dir).unwrap();
    assert!(run(&ARGS, &foreign_dir, CAPTURE, RAW, BUDGET).is_err());

    let mut s = segment();
    s["scope"] = json!(3);
    let foreign_capture = serde_json::to_vec(&[s]).unwrap();
    assert!(run(&ARGS, DIRECTORY, &foreign_capture, RAW, BUDGET).is_err());

    let report = |raw: &str, limit| run(&ARGS, DIRECTORY, CAPTURE, raw, limit);
    for tail in ["{".to_owned(), RAW.to_owned(), RAW.replace("east", "west")] {
        assert!(report(&format!("{RAW}\n{tail}"), BUDGET).is_err());
    }
    // Out-of-window values before from_ms and at/after until_ms must still validate.
    assert!(report(&RAW.replace("[1,2.5", "[false,2.5"), BUDGET).is_err());
    assert!(report(&RAW.replace(",9]", ",true]"), BUDGET).is_err());

    let full = report(RAW, BUDGET).unwrap();
    assert_eq!(report(RAW, full.len()).unwrap(), full);
    assert!(report(RAW, full.len() - 1).is_err());
}
