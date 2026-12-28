// SPDX-License-Identifier: Apache-2.0

use super::demo::links::watch::Limits;
use super::demo::observed_batch::{
    export, replay_observed, watch_grant, DEFAULT_AS_OF_MS, DEFAULT_KEEP_ALIVE_SECONDS, FLOW_GRANT,
    OBSERVATIONS, POD_WATCH, SERVICE_WATCH,
};
use super::*;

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

fn run_json(items: &[&str]) -> Value {
    let mut out = Vec::new();
    demo::run(&args(items), &mut out).unwrap();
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

#[test]
fn cli_observed_batch_requires_opt_in_and_prints_deduped_selectors_with_recency_contrast() {
    assert!(!has_json_key(
        &json!({"recency": {"expires_at_ms": 1016}}),
        "at_ms"
    ));
    assert!(has_json_key(
        &json!({"entries": [{"observation": {"at_ms": 16}}]}),
        "at_ms"
    ));
    for invalid in [
        &["--observed-batch"][..],
        &["--observed-batch", "--enable"][..],
        &["--enable", "--revoke-last"][..],
        &["--enable", "--observed-batch", "32"][..],
        &["--enable", "--observed-batch", "32", "1", "extra"][..],
        &["--enable", "--observed-batch", "--revoke-last", "32", "1"][..],
        &["--enable", "--observed-batch", "29", "1"][..],
        &["--enable", "--observed-batch", "32", "0"][..],
        &["--enable", "--observed-batch", "32", "3601"][..],
        &["--enable", "--observed-batch", "1100", "1"][..],
        &["--enable", "--observed-batch", "not-a-num", "1"][..],
    ] {
        let mut out = Vec::new();
        assert!(demo::run(&args(invalid), &mut out).is_err(), "{invalid:?}");
        assert!(out.is_empty(), "{invalid:?}");
    }

    let report = run_json(&["--enable", "--observed-batch"]);
    let expected_watermark = json!({"epoch": 1, "committed_seq": 1});
    assert_eq!(report["scope"], 2);
    assert_eq!(report["cluster"], "east");
    assert_eq!(report["namespace"], "prod");
    assert_eq!(report["tablet"], 1);
    assert_eq!(report["watermark"], expected_watermark);

    let entries = report["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 2);
    let series = &entries[0]["observation"]["historical"]["conditions"][0]["link"]["confirmed_by"]
        ["series_id"];
    assert!(series.as_u64().is_some_and(|id| id != 0));

    let expected = [
        (
            json!([0, 1]),
            "svc-a",
            "pod-a",
            16,
            1016,
            "unknown_membership_continuity",
        ),
        (json!([2]), "svc-b", "pod-b", 30, 1030, "recent"),
    ];
    for (entry, (indices, service_uid, pod_uid, at_ms, expires_at_ms, status)) in
        entries.iter().zip(expected)
    {
        assert_eq!(entry["source_indices"], indices);
        assert_eq!(
            entry["observation"]["recency"],
            json!({
                "last_observed_ms": at_ms,
                "as_of_ms": DEFAULT_AS_OF_MS,
                "expires_at_ms": expires_at_ms,
                "status": status
            })
        );
        let historical = &entry["observation"]["historical"];
        assert_eq!(historical["scope"], 2);
        assert_eq!(historical["cluster"], "east");
        assert_eq!(historical["namespace"], "prod");
        assert_eq!(historical["tablet"], 1);
        assert_eq!(historical["watermark"], expected_watermark);
        assert_eq!(historical["gaps"], json!([]));
        let conditions = historical["conditions"].as_array().unwrap();
        assert_eq!(conditions.len(), 2);
        for (condition, binding) in conditions.iter().zip([
            json!({"signal": "logs", "source_id": 3, "severity_min": "Warn", "limit": 50}),
            json!({"signal": "traces", "source_id": 7, "error_only": true, "limit": 20}),
        ]) {
            assert_eq!(
                *condition,
                json!({
                    "service_uid": service_uid,
                    "inferred_via": "observed_via_service",
                    "link": {
                        "pod_uid": pod_uid,
                        "inclusive_ms": {"min_ts": at_ms, "max_ts": at_ms},
                        "binding": binding,
                        "confirmed_by": {"series_id": series, "timestamp_ms": at_ms}
                    }
                })
            );
        }
    }
}

#[test]
fn cli_observed_batch_contrasts_recent_continuity_gap_and_expired_without_widening_selectors() {
    let default_report = run_json(&["--enable", "--observed-batch"]);
    let default_entries = default_report["entries"].as_array().unwrap();

    for (as_of, status_a, status_b) in [
        ("32", "unknown_membership_continuity", "recent"),
        (
            "33",
            "unknown_membership_continuity",
            "unknown_membership_continuity",
        ),
        ("1020", "expired", "unknown_membership_continuity"),
        ("1030", "expired", "expired"),
    ] {
        let report = run_json(&["--enable", "--observed-batch", as_of, "1"]);
        let as_of_ms: i64 = as_of.parse().unwrap();
        let entries = report["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0]["source_indices"], json!([0, 1]));
        assert_eq!(entries[1]["source_indices"], json!([2]));
        assert_eq!(
            entries[0]["observation"]["recency"],
            json!({
                "last_observed_ms": 16,
                "as_of_ms": as_of_ms,
                "expires_at_ms": 1016,
                "status": status_a
            })
        );
        assert_eq!(
            entries[1]["observation"]["recency"],
            json!({
                "last_observed_ms": 30,
                "as_of_ms": as_of_ms,
                "expires_at_ms": 1030,
                "status": status_b
            })
        );
        // Changing review time or crossing expiry never widens or shifts the 1 ms selectors.
        assert_eq!(
            entries[0]["observation"]["historical"],
            default_entries[0]["observation"]["historical"]
        );
        assert_eq!(
            entries[1]["observation"]["historical"],
            default_entries[1]["observation"]["historical"]
        );
    }
}

#[test]
fn cli_observed_batch_revoke_last_fails_closed_with_empty_stdout_while_prefix_stays_valid() {
    for revoked_cli in [
        &["--enable", "--observed-batch", "--revoke-last"][..],
        &["--enable", "--observed-batch", "1020", "1", "--revoke-last"][..],
        &["--enable", "--observed-batch", "1030", "1", "--revoke-last"][..],
    ] {
        let mut out = Vec::new();
        let err = demo::run(&args(revoked_cli), &mut out).unwrap_err();
        assert!(
            err.to_string().contains("Forbidden"),
            "unexpected error for {revoked_cli:?}: {err}"
        );
        assert!(out.is_empty(), "stdout must stay empty for {revoked_cli:?}");
    }

    // Confirm on the same watch capture and committed pool that the prefix
    // (indices 0 and 1) is authorized under the revoked grant while adding the
    // unauthorized last entry rejects the whole batch with Forbidden.
    let capture =
        Capture::import_watch(export(SERVICE_WATCH), export(POD_WATCH), Limits::MAX).unwrap();
    let links = capture.register(&[LOGS, TRACES]).unwrap();
    let (_root, mut pool) = setup();
    replay_observed(&mut pool).unwrap();
    let revoked = watch_grant(true).unwrap();

    for as_of_ms in [1020, 1030] {
        let prefix = links
            .observed_as_of(as_of_ms, DEFAULT_KEEP_ALIVE_SECONDS)
            .resolve_batch(
                &revoked,
                FLOW_GRANT,
                &pool,
                &OBSERVATIONS[..2],
                Signals::Both,
                MAX,
            )
            .unwrap();
        assert_eq!(prefix.entries.len(), 1);
        assert_eq!(prefix.entries[0].source_indices, vec![0, 1]);
        assert_eq!(
            prefix.entries[0].observation.historical.conditions[0]
                .link
                .pod_uid,
            "pod-a"
        );
        assert_eq!(
            links
                .observed_as_of(as_of_ms, DEFAULT_KEEP_ALIVE_SECONDS)
                .resolve_batch(
                    &revoked,
                    FLOW_GRANT,
                    &pool,
                    &OBSERVATIONS,
                    Signals::Both,
                    MAX
                ),
            Err(LinkError::Forbidden)
        );
    }
}

#[test]
fn observed_batch_never_promotes_candidates_or_neighbor_samples_and_keeps_original_cli() {
    let capture =
        Capture::import_watch(export(SERVICE_WATCH), export(POD_WATCH), Limits::MAX).unwrap();
    let links = capture.register(&[LOGS, TRACES]).unwrap();
    let (_root, mut pool) = setup();
    replay_observed(&mut pool).unwrap();
    let auth = watch_grant(false).unwrap();

    // Candidate membership spans [16, 20) and [30, 33) with committed points at 19 and 32.
    let candidates = links
        .resolve(&auth, &pool, 8, 42, Signals::Both, MAX)
        .unwrap();
    assert_eq!(candidates.conditions.len(), 4);
    assert!(candidates
        .conditions
        .iter()
        .all(|c| c.inferred_via == "endpoint_slice"));
    assert_eq!(candidates.conditions[0].link.window, range(16, 20));
    assert_eq!(candidates.conditions[2].link.window, range(30, 33));

    // Observed batch only emits exact 1 ms selectors for the attested observations.
    let batch = links
        .observed_as_of(DEFAULT_AS_OF_MS, DEFAULT_KEEP_ALIVE_SECONDS)
        .resolve_batch(&auth, FLOW_GRANT, &pool, &OBSERVATIONS, Signals::Both, MAX)
        .unwrap();
    assert_eq!(batch.entries.len(), 2);
    assert_eq!(
        batch.entries[0].observation.historical.conditions[0]
            .link
            .window,
        range(16, 17)
    );
    assert_eq!(
        batch.entries[1].observation.historical.conditions[0]
            .link
            .window,
        range(30, 31)
    );

    // A candidate-only VIP event at certified instant 19 (which has a committed
    // metric sample) is never promoted to actual traffic.
    let vip_only = serde_json::to_vec(&[json!({
        "scope": 2,
        "cluster": "east",
        "namespace": "prod",
        "source": FLOW_GRANT.source,
        "event_id": "vip-only-19",
        "at_ms": 19,
        "protocol": "TCP",
        "caller": {"pod_uid": "pod-a", "instance": "192.0.2.8:8080"},
        "service": {"vip": "10.96.0.42:80", "service_uid": "svc-a"}
    })])
    .unwrap();
    assert_eq!(
        links
            .observed_as_of(DEFAULT_AS_OF_MS, DEFAULT_KEEP_ALIVE_SECONDS)
            .resolve_batch(
                &auth,
                FLOW_GRANT,
                &pool,
                &[OBSERVATIONS[0], vip_only.as_slice()],
                Signals::Both,
                MAX,
            ),
        Err(LinkError::Unknown)
    );

    // Original CLI command with explicit window remains unchanged.
    let mut out = Vec::new();
    demo::run(&args(&["--enable", "30", "31"]), &mut out).unwrap();
    let original: Value = serde_json::from_slice(&out).unwrap();
    assert_eq!(original["conditions"].as_array().unwrap().len(), 2);
    assert_eq!(original["conditions"][0]["service_uid"], "service-1");
    assert_eq!(original["conditions"][0]["inferred_via"], "endpoint_slice");
    assert_eq!(original["conditions"][0]["link"]["pod_uid"], "pod-b");
    assert_eq!(
        original["conditions"][0]["link"]["inclusive_ms"],
        json!({"min_ts": 30, "max_ts": 30})
    );
}
