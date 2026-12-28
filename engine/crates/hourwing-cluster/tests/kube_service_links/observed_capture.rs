// SPDX-License-Identifier: Apache-2.0

use super::demo::links::watch::Limits;
use super::demo::observed_batch::{
    export, replay_observed, watch_grant, DEFAULT_AS_OF_MS, DEFAULT_KEEP_ALIVE_SECONDS, FLOW_GRANT,
    OBSERVATIONS, POD_WATCH, SERVICE_WATCH,
};
use super::demo::observed_capture::MAX_INPUT_BYTES;
use super::*;

const CAPTURE_FIXTURE: &[u8] =
    include_bytes!("../../examples/kube_service_links/observations.json");

fn args(items: &[&str]) -> Vec<String> {
    items.iter().map(|s| (*s).to_string()).collect()
}

fn has_json_key(value: &Value, forbidden: &str) -> bool {
    match value {
        Value::Object(map) => {
            map.contains_key(forbidden)
                || map.values().any(|nested| has_json_key(nested, forbidden))
        }
        Value::Array(items) => items.iter().any(|item| has_json_key(item, forbidden)),
        _ => false,
    }
}

fn run_capture_json(items: &[&str], input: &[u8]) -> Value {
    let mut out = Vec::new();
    demo::run_with_input(&args(items), input, &mut out).unwrap();
    let printed = String::from_utf8(out).unwrap();
    for private in [
        "export-a",
        "obs-svc-a-16",
        "obs-svc-b-30",
        "caller",
        "event_id",
        "instance",
        "192.0.2.",
        "10.96.",
        "slice-a",
        "slice-b",
        "checkout-pod",
        "http_requests_total",
        "://",
    ] {
        assert!(!printed.contains(private), "{private}");
    }
    let parsed: Value = serde_json::from_str(&printed).unwrap();
    assert!(!has_json_key(&parsed, "at_ms"), "at_ms");
    parsed
}

fn run_batch_json(items: &[&str]) -> Value {
    let mut out = Vec::new();
    demo::run(&args(items), &mut out).unwrap();
    serde_json::from_slice(&out).unwrap()
}

// Keep each fixture's original bytes verbatim without re-encoding.
fn join_rows(rows: &[&[u8]]) -> Vec<u8> {
    let bodies: Vec<_> = rows
        .iter()
        .map(|row| std::str::from_utf8(&row[1..row.len() - 1]).unwrap())
        .collect();
    format!("[{}]", bodies.join(",")).into_bytes()
}

#[test]
fn cli_observed_capture_requires_opt_in_and_matches_batch_on_source_indices_ms_recency_and_gaps() {
    for invalid in [
        &["--observed-capture"][..],
        &["--observed-capture", "--enable"][..],
        &["--enable", "--observed-capture", "32"][..],
        &["--enable", "--observed-capture", "32", "1", "extra"][..],
        &["--enable", "--observed-capture", "--revoke-last", "32", "1"][..],
        &["--enable", "--observed-capture", "29", "1"][..],
        &["--enable", "--observed-capture", "32", "0"][..],
        &["--enable", "--observed-capture", "32", "3601"][..],
        &["--enable", "--observed-capture", "1100", "1"][..],
        &["--enable", "--observed-capture", "secret-bad-as-of", "1"][..],
    ] {
        let mut out = Vec::new();
        let err = demo::run_with_input(&args(invalid), CAPTURE_FIXTURE, &mut out).unwrap_err();
        assert!(out.is_empty(), "{invalid:?}");
        assert!(
            !err.to_string().contains("secret-bad-as-of"),
            "error leaked raw arg: {err}"
        );
    }

    // Empty stdin fails closed even via the legacy `demo::run` helper.
    let mut empty_out = Vec::new();
    assert!(demo::run(&args(&["--enable", "--observed-capture"]), &mut empty_out).is_err());
    assert!(empty_out.is_empty());

    let default_capture = run_capture_json(&["--enable", "--observed-capture"], CAPTURE_FIXTURE);
    let default_batch = run_batch_json(&["--enable", "--observed-batch"]);
    let expected_watermark = json!({"epoch": 1, "committed_seq": 1});
    assert_eq!(default_capture["scope"], 2);
    assert_eq!(default_capture["cluster"], "east");
    assert_eq!(default_capture["namespace"], "prod");
    assert_eq!(default_capture["tablet"], 1);
    assert_eq!(default_capture["watermark"], expected_watermark);
    assert_eq!(default_capture["watermark"], default_batch["watermark"]);

    let capture_entries = default_capture["entries"].as_array().unwrap();
    let batch_entries = default_batch["entries"].as_array().unwrap();
    assert_eq!(capture_entries.len(), 2);
    assert_eq!(batch_entries.len(), 2);
    // Out-of-order array with non-adjacent replays preserves first-seen order
    // (`svc-b@30` at [0, 2], `svc-a@16` at [1, 3]) while matching `--observed-batch`'s
    // exact 1 ms historical selectors and recency evaluations.
    assert_eq!(capture_entries[0]["source_indices"], json!([0, 2]));
    assert_eq!(capture_entries[1]["source_indices"], json!([1, 3]));
    assert_eq!(batch_entries[0]["source_indices"], json!([0, 1]));
    assert_eq!(batch_entries[1]["source_indices"], json!([2]));
    assert_eq!(
        capture_entries[0]["observation"],
        batch_entries[1]["observation"]
    );
    assert_eq!(
        capture_entries[1]["observation"],
        batch_entries[0]["observation"]
    );

    // Direct parity with `resolve_batch` on the exact same out-of-order rows.
    let [early, _replay, late] = OBSERVATIONS;
    let reordered_rows = [late, early, late, early];
    let capture =
        Capture::import_watch(export(SERVICE_WATCH), export(POD_WATCH), Limits::MAX).unwrap();
    let links = capture.register(&[LOGS, TRACES]).unwrap();
    let (_root, mut pool) = setup();
    replay_observed(&mut pool).unwrap();
    let auth = watch_grant(false).unwrap();
    let direct_batch = links
        .observed_as_of(DEFAULT_AS_OF_MS, DEFAULT_KEEP_ALIVE_SECONDS)
        .resolve_batch(
            &auth,
            FLOW_GRANT,
            &pool,
            &reordered_rows,
            Signals::Both,
            MAX,
        )
        .unwrap();
    assert_eq!(
        default_capture,
        serde_json::to_value(&direct_batch).unwrap()
    );

    // Contrast recent, continuity gap and expiry boundaries without widening 1 ms selectors.
    for (as_of, status_b, status_a) in [
        ("32", "recent", "unknown_membership_continuity"),
        (
            "33",
            "unknown_membership_continuity",
            "unknown_membership_continuity",
        ),
        ("1020", "unknown_membership_continuity", "expired"),
        ("1030", "expired", "expired"),
    ] {
        let cap = run_capture_json(
            &["--enable", "--observed-capture", as_of, "1"],
            CAPTURE_FIXTURE,
        );
        let bat = run_batch_json(&["--enable", "--observed-batch", as_of, "1"]);
        let as_of_ms: i64 = as_of.parse().unwrap();
        let cap_entries = cap["entries"].as_array().unwrap();
        let bat_entries = bat["entries"].as_array().unwrap();
        assert_eq!(cap_entries.len(), 2);
        assert_eq!(cap_entries[0]["source_indices"], json!([0, 2]));
        assert_eq!(cap_entries[1]["source_indices"], json!([1, 3]));
        assert_eq!(cap_entries[0]["observation"], bat_entries[1]["observation"]);
        assert_eq!(cap_entries[1]["observation"], bat_entries[0]["observation"]);
        assert_eq!(
            cap_entries[0]["observation"]["recency"],
            json!({
                "last_observed_ms": 30,
                "as_of_ms": as_of_ms,
                "expires_at_ms": 1030,
                "status": status_b
            })
        );
        assert_eq!(
            cap_entries[1]["observation"]["recency"],
            json!({
                "last_observed_ms": 16,
                "as_of_ms": as_of_ms,
                "expires_at_ms": 1016,
                "status": status_a
            })
        );
        assert_eq!(
            cap_entries[0]["observation"]["historical"],
            capture_entries[0]["observation"]["historical"]
        );
        assert_eq!(
            cap_entries[1]["observation"]["historical"],
            capture_entries[1]["observation"]["historical"]
        );
    }
}

#[test]
fn cli_observed_capture_rejects_bad_inputs_without_stdout_or_leaks() {
    let [early, _replay, late] = OBSERVATIONS;
    let [late_row]: [Value; 1] = serde_json::from_slice(late).unwrap();

    // Wrong source, candidate-only (VipOnly), direct-only, missing committed sample (31),
    // watch gap (25), conflicting duplicate event_id and unknown field all fail closed.
    let mut wrong_source = late_row.clone();
    wrong_source["source"] = json!("secret-foreign-source");
    wrong_source["event_id"] = json!("secret-wrong-src-id");

    let mut vip_only = late_row.clone();
    vip_only["event_id"] = json!("secret-vip-only-id");
    vip_only["at_ms"] = json!(19);
    vip_only["caller"] = json!({"pod_uid": "pod-a", "instance": "192.0.2.8:8080"});
    vip_only["service"] = json!({"vip": "10.96.0.42:80", "service_uid": "svc-a"});
    vip_only["backend"] = Value::Null;

    let mut direct_only = late_row.clone();
    direct_only["event_id"] = json!("secret-direct-only-id");
    direct_only["service"] = Value::Null;

    let mut missing_sample = late_row.clone();
    missing_sample["event_id"] = json!("secret-missing-sample-id");
    missing_sample["at_ms"] = json!(31);

    let mut watch_gap = late_row.clone();
    watch_gap["event_id"] = json!("secret-watch-gap-id");
    watch_gap["at_ms"] = json!(25);

    let mut conflicting_id = late_row.clone();
    conflicting_id["event_id"] = json!("obs-svc-a-16");

    let mut extra_field = late_row;
    extra_field["secret_extra_key"] = json!("secret-extra-val");

    for (label, row, expected_err, secret) in [
        (
            "wrong_source",
            wrong_source,
            "Forbidden",
            "secret-foreign-source",
        ),
        ("vip_only", vip_only, "Unknown", "secret-vip-only-id"),
        (
            "direct_only",
            direct_only,
            "Unknown",
            "secret-direct-only-id",
        ),
        (
            "missing_sample",
            missing_sample,
            "Unknown",
            "secret-missing-sample-id",
        ),
        ("watch_gap", watch_gap, "Unknown", "secret-watch-gap-id"),
        ("conflicting_id", conflicting_id, "Unknown", "obs-svc-a-16"),
        (
            "extra_field",
            extra_field,
            "InvalidInput",
            "secret-extra-val",
        ),
    ] {
        let bad_row = serde_json::to_vec(&[row]).unwrap();
        let payload = join_rows(&[early, &bad_row]);
        let mut out = Vec::new();
        let err = demo::run_with_input(
            &args(&["--enable", "--observed-capture"]),
            payload.as_slice(),
            &mut out,
        )
        .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains(expected_err), "{label}: unexpected err {msg}");
        assert!(out.is_empty(), "{label}: stdout must stay empty");
        assert!(
            !msg.contains(secret),
            "{label}: error leaked {secret}: {msg}"
        );
    }

    // Raw duplicate JSON fields must be rejected directly without re-encoding.
    for (key, dup_prefix, secret) in [
        (
            r#""source":"#,
            r#""source":"secret-dup-source","source":"#,
            "secret-dup-source",
        ),
        (
            r#""pod_uid":"#,
            r#""pod_uid":"secret-dup-pod","pod_uid":"#,
            "secret-dup-pod",
        ),
    ] {
        let bad = std::str::from_utf8(late)
            .unwrap()
            .replacen(key, dup_prefix, 1);
        let payload = join_rows(&[early, bad.as_bytes()]);
        let mut out = Vec::new();
        let err = demo::run_with_input(
            &args(&["--enable", "--observed-capture"]),
            payload.as_slice(),
            &mut out,
        )
        .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("InvalidInput"), "{key}: unexpected err {msg}");
        assert!(out.is_empty(), "{key}: stdout must stay empty");
        assert!(!msg.contains(secret), "{key}: error leaked {secret}: {msg}");
    }

    // Malformed / empty arrays fail closed with empty stdout and no raw echo.
    for invalid in [
        b"".as_slice(),
        b"[]",
        b"{}",
        b"[null]",
        b"secret-not-json-payload",
    ] {
        let mut out = Vec::new();
        let err = demo::run_with_input(
            &args(&["--enable", "--observed-capture"]),
            invalid,
            &mut out,
        )
        .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("InvalidInput"), "unexpected err {msg}");
        assert!(out.is_empty(), "stdout must stay empty");
        assert!(
            !msg.contains("secret-not-json-payload"),
            "leaked raw input: {msg}"
        );
    }
}

#[test]
fn cli_observed_capture_revoke_last_and_size_bounds_fail_closed_and_keep_legacy_cli() {
    let [early, replay, late] = OBSERVATIONS;

    // Authorized prefix succeeds under `--revoke-last` when evaluation does not
    // scan across the revoked `svc-b` generation (at `as_of_ms = 19`, or once
    // expired at `1020`/`1030`), while appending the revoked last item (`svc-b`)
    // rejects the whole capture with empty stdout.
    let prefix_only = join_rows(&[early, replay]);
    for (as_of, status) in [("19", "recent"), ("1020", "expired"), ("1030", "expired")] {
        let prefix_report = run_capture_json(
            &[
                "--enable",
                "--observed-capture",
                as_of,
                "1",
                "--revoke-last",
            ],
            &prefix_only,
        );
        let prefix_entries = prefix_report["entries"].as_array().unwrap();
        assert_eq!(prefix_entries.len(), 1);
        assert_eq!(prefix_entries[0]["source_indices"], json!([0, 1]));
        assert_eq!(
            prefix_entries[0]["observation"]["historical"]["conditions"][0]["link"]["pod_uid"],
            "pod-a"
        );
        assert_eq!(
            prefix_entries[0]["observation"]["recency"]["status"],
            status
        );
    }

    let revoked_last = join_rows(&[early, replay, late]);
    for payload in [revoked_last.as_slice(), CAPTURE_FIXTURE] {
        for cli in [
            &["--enable", "--observed-capture", "--revoke-last"][..],
            &[
                "--enable",
                "--observed-capture",
                "1020",
                "1",
                "--revoke-last",
            ][..],
            &[
                "--enable",
                "--observed-capture",
                "1030",
                "1",
                "--revoke-last",
            ][..],
        ] {
            let mut out = Vec::new();
            let err = demo::run_with_input(&args(cli), payload, &mut out).unwrap_err();
            let msg = err.to_string();
            assert!(msg.contains("Forbidden"), "{cli:?}: unexpected err {msg}");
            assert!(out.is_empty(), "{cli:?}: stdout must stay empty");
            assert!(!msg.contains("obs-svc-b-30"), "error leaked input: {msg}");
        }
    }

    // Exact MAX_INPUT_BYTES succeeds; MAX_INPUT_BYTES + 1 and unbounded streams
    // fail closed with Budget, empty stdout and no input echo.
    let mut exact_limit = CAPTURE_FIXTURE.to_vec();
    exact_limit.resize(MAX_INPUT_BYTES, b' ');
    assert_eq!(
        run_capture_json(&["--enable", "--observed-capture"], &exact_limit),
        run_capture_json(&["--enable", "--observed-capture"], CAPTURE_FIXTURE)
    );

    let mut oversized_secret = b"SECRET-OVERSIZED-CAPTURE".to_vec();
    oversized_secret.resize(MAX_INPUT_BYTES + 1, b' ');
    let mut out = Vec::new();
    let err = demo::run_with_input(
        &args(&["--enable", "--observed-capture"]),
        oversized_secret.as_slice(),
        &mut out,
    )
    .unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("Budget"), "unexpected err {msg}");
    assert!(out.is_empty(), "stdout must stay empty");
    assert!(
        !msg.contains("SECRET-OVERSIZED-CAPTURE"),
        "error leaked input: {msg}"
    );

    let mut stream_out = Vec::new();
    let stream_err = demo::run_with_input(
        &args(&["--enable", "--observed-capture"]),
        std::io::repeat(b' '),
        &mut stream_out,
    )
    .unwrap_err();
    assert!(
        stream_err.to_string().contains("Budget"),
        "unexpected stream err: {stream_err}"
    );
    assert!(stream_out.is_empty());

    // Original CLI commands (`--enable FROM UNTIL` and `--enable --observed-batch`) stay unchanged.
    let mut orig_out = Vec::new();
    demo::run(&args(&["--enable", "30", "31"]), &mut orig_out).unwrap();
    let orig: Value = serde_json::from_slice(&orig_out).unwrap();
    assert_eq!(orig["conditions"].as_array().unwrap().len(), 2);
    assert_eq!(orig["conditions"][0]["service_uid"], "service-1");
    assert_eq!(orig["conditions"][0]["inferred_via"], "endpoint_slice");
    assert_eq!(orig["conditions"][0]["link"]["pod_uid"], "pod-b");

    let batch = run_batch_json(&["--enable", "--observed-batch"]);
    assert_eq!(batch["entries"].as_array().unwrap().len(), 2);
}
