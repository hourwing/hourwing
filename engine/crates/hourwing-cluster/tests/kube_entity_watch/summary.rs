// SPDX-License-Identifier: Apache-2.0

use super::*;

const ARGS: [&str; 6] = [
    "--summary",
    "pod",
    "points.jsonl",
    "deployment-a",
    "16",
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

fn summary(args: &[&str], directory: &[u8], capture: &[u8], raw: &str) -> Value {
    let bytes = run(args, directory, capture, raw, BUDGET).unwrap();
    assert_eq!(bytes.last(), Some(&b'\n'));
    serde_json::from_slice(&bytes).unwrap()
}

#[test]
fn reused_name_and_socket_keep_generations_and_count_only_in_window_samples() {
    let report = summary(&ARGS, DIRECTORY, CAPTURE, RAW);
    assert_eq!(
        report,
        json!({
            "scope": 2, "cluster": "east", "namespace": "prod",
            "metric": METRIC, "binding": "pod", "watermark": WM,
            "deployment_uid": "deployment-a", "from_ms": 16, "until_ms": 40,
            "points_in_window": 7, "matched_points": 4, "other_deployment_points": 0,
            "unresolved_by_reason": {"HistoryGap": 2, "NaNOrStale": 1},
            "contributors": [
                {"pod_uid":"pod-a","pod":"checkout-pod","node_uid":"node-a",
                 "points":2,"first_ms":16,"last_ms":19},
                {"pod_uid":"pod-b","pod":"checkout-pod","node_uid":"node-a",
                 "points":2,"first_ms":30,"last_ms":39}
            ]
        })
    );
    let mut narrow = ARGS;
    narrow[4] = "19";
    narrow[5] = "30";
    let report = summary(&narrow, DIRECTORY, CAPTURE, RAW);
    assert_eq!(report["points_in_window"], 3);
    assert_eq!(
        report["contributors"],
        json!([
            {"pod_uid":"pod-a","pod":"checkout-pod","node_uid":"node-a",
             "points":1,"first_ms":19,"last_ms":19}
        ])
    );
}

#[test]
fn multiple_series_contribute_independently_but_a_conflicting_uid_never_falls_back() {
    let mut dir: Value = serde_json::from_slice(DIRECTORY).unwrap();
    let mut extra = dir["series"][0].clone();
    extra["series_id"] = json!(2);
    extra["canonical_labels"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name":"pod_uid","value":"pod-a"}));
    dir["series"].as_array_mut().unwrap().push(extra);
    let bytes = serde_json::to_vec(&dir).unwrap();
    let mut row: Value = serde_json::from_str(RAW).unwrap();
    row["metric"]["pod_uid"] = json!("pod-a");
    row["timestamps"] = json!([18, 19, 30]);
    row["values"] = json!([100, "Infinity", 200]);
    let first = summary(&ARGS, &bytes, CAPTURE, &format!("{RAW}\n{row}"));
    assert_eq!(
        first,
        summary(&ARGS, &bytes, CAPTURE, &format!("{row}\n{RAW}"))
    );
    assert_eq!(first["points_in_window"], 10);
    assert_eq!(first["matched_points"], 6);
    assert_eq!(first["contributors"][0]["points"], 4);
    assert_eq!(first["contributors"][0]["first_ms"], 16);
    assert_eq!(first["contributors"][0]["last_ms"], 19);
    assert_eq!(first["contributors"][1]["points"], 2);
    assert_eq!(
        first["unresolved_by_reason"],
        json!({
            "HistoryGap": 2, "NaNOrStale": 1, "PodUidConflict": 1
        })
    );
    dir["series"][1]["first_origin"]["tablet_seq"] = json!(2);
    let later = serde_json::to_vec(&dir).unwrap();
    assert!(run(&ARGS, &later, CAPTURE, &format!("{RAW}\n{row}"), BUDGET).is_err());
}

#[test]
fn exact_deployment_uid_hides_the_other_generations_pod_and_node() {
    // At Pod recreation, also replace the node and transfer its ReplicaSet.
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
    let events = s["watch"][2]["events"].as_array_mut().unwrap();
    events.extend([
        json!({"type":"DELETED","object":old}),
        json!({"type":"ADDED","object":new}),
        json!({"type":"MODIFIED","object":rs}),
        json!({"type":"ADDED","object":{
            "apiVersion":"apps/v1","kind":"Deployment",
            "metadata":{"name":"canary","namespace":"prod","uid":"deployment-a-canary",
                        "resourceVersion":"new-deployment"}
        }}),
    ]);
    s["watch"][2]["confirmed_bindings"][0]["target"]["uid"] = json!("node-secret");
    let capture = serde_json::to_vec(&[s]).unwrap();
    let report = summary(&ARGS, DIRECTORY, &capture, RAW);
    assert_eq!(report["other_deployment_points"], 2);
    assert_eq!(report["matched_points"], 2);
    assert_eq!(report["contributors"][0]["pod_uid"], "pod-a");
    for hidden in ["canary", "pod-b", "node-secret", ENDPOINT] {
        assert!(!report.to_string().contains(hidden));
    }
    let mut args = ARGS;
    args[3] = "deployment-a-canary";
    let other = summary(&args, DIRECTORY, &capture, RAW);
    assert_eq!(other["other_deployment_points"], 2);
    assert_eq!(
        other["contributors"],
        json!([
            {"pod_uid":"pod-b","pod":"checkout-pod","node_uid":"node-secret",
             "points":2,"first_ms":30,"last_ms":39}
        ])
    );
    args[3] = "deployment";
    let prefix = summary(&args, DIRECTORY, &capture, RAW);
    assert_eq!(prefix["contributors"], json!([]));
    assert_eq!(prefix["other_deployment_points"], 4);
    assert_eq!(
        prefix["unresolved_by_reason"],
        report["unresolved_by_reason"]
    );
}

#[test]
fn empty_export_empty_window_and_unconfirmed_placement_are_distinct() {
    let mut empty = ARGS;
    empty[4] = "18";
    empty[5] = "19";
    for report in [
        summary(&ARGS, DIRECTORY, CAPTURE, ""),
        summary(&empty, DIRECTORY, CAPTURE, RAW),
    ] {
        assert_eq!(report["points_in_window"], 0);
        assert_eq!(report["matched_points"], 0);
        assert_eq!(report["other_deployment_points"], 0);
        assert_eq!(report["contributors"], json!([]));
        assert_eq!(report["unresolved_by_reason"], json!({}));
    }
    let mut s = segment();
    s["watch"][2]["confirmed_bindings"][0]["target"]["uid"] = Value::Null;
    let capture = serde_json::to_vec(&[s]).unwrap();
    let mut args = ARGS;
    args[4] = "30";
    let gap = summary(&args, DIRECTORY, &capture, RAW);
    assert_eq!(gap["points_in_window"], 2);
    assert_eq!(gap["contributors"], json!([]));
    assert_eq!(gap["unresolved_by_reason"], json!({"HistoryGap":2}));
}

#[test]
fn an_instance_alone_needs_the_explicit_direct_pod_binding() {
    let mut dir: Value = serde_json::from_slice(DIRECTORY).unwrap();
    let labels = &mut dir["series"][0]["canonical_labels"];
    assert_eq!(labels.as_array_mut().unwrap().pop().unwrap()["name"], "pod");
    let mut row: Value = serde_json::from_str(RAW).unwrap();
    row["metric"].as_object_mut().unwrap().remove("pod");
    let bytes = serde_json::to_vec(&dir).unwrap();
    let raw = row.to_string();
    let ordinary = summary(&ARGS, &bytes, CAPTURE, &raw);
    assert_eq!(ordinary["contributors"], json!([]));
    assert_eq!(
        ordinary["unresolved_by_reason"],
        json!({"NoTrustedIdentity":6,"NaNOrStale":1})
    );
    let mut direct = ARGS;
    direct[1] = "direct-pod";
    let explicit = summary(&direct, &bytes, CAPTURE, &raw);
    assert_eq!(explicit["matched_points"], 4);
    assert_eq!(
        explicit["contributors"],
        summary(&ARGS, DIRECTORY, CAPTURE, RAW)["contributors"]
    );
}

#[test]
fn require_explicit_uid_and_both_ordered_integer_bounds_and_keep_export_syntax() {
    for len in 1..ARGS.len() {
        assert!(run(&ARGS[..len], DIRECTORY, CAPTURE, RAW, BUDGET).is_err());
    }
    for (index, bad) in [
        (1, "auto"),
        (3, ""),
        (3, " "),
        (4, "40"),
        (5, "15"),
        (5, "40.5"),
    ] {
        let mut args = ARGS;
        args[index] = bad;
        assert!(run(&args, DIRECTORY, CAPTURE, RAW, BUDGET).is_err());
    }
    let old = run(
        &["--export", "pod", ARGS[2]],
        DIRECTORY,
        CAPTURE,
        RAW,
        BUDGET,
    )
    .unwrap();
    assert_eq!(std::str::from_utf8(&old).unwrap().lines().count(), 9);
}

#[test]
fn invalid_tail_foreign_inputs_and_budget_fail_the_entire_report() {
    let mut dir: Value = serde_json::from_slice(DIRECTORY).unwrap();
    dir["series"][0]["scope_id"] = json!(3);
    let foreign = serde_json::to_vec(&dir).unwrap();
    assert!(run(&ARGS, &foreign, CAPTURE, RAW, BUDGET).is_err());
    let mut s = segment();
    s["scope"] = json!(3);
    let foreign = serde_json::to_vec(&[s]).unwrap();
    assert!(run(&ARGS, DIRECTORY, &foreign, RAW, BUDGET).is_err());
    let report = |raw: &str, limit| run(&ARGS, DIRECTORY, CAPTURE, raw, limit);
    for tail in ["{".to_owned(), RAW.to_owned(), RAW.replace("east", "west")] {
        assert!(report(&format!("{RAW}\n{tail}"), BUDGET).is_err());
    }
    // The first value is outside the window but still must be valid.
    assert!(report(&RAW.replace("[1,2.5", "[false,2.5"), BUDGET).is_err());
    let full = report(RAW, BUDGET).unwrap();
    assert_eq!(report(RAW, full.len()).unwrap(), full);
    assert!(report(RAW, full.len() - 1).is_err());
}
