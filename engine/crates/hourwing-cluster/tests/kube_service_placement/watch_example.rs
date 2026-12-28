// SPDX-License-Identifier: Apache-2.0
//! Regression tests for the explicit `--enable --watch-example` mode in
//! `kube_service_placement`.

use super::demo::placement::watch::{Export, Limits, Source};
use super::demo::watch_example::{
    export, grant as watch_grant, import as import_watch_example, write_read, WatchCapture, ISSUER,
    POD_WATCH, SAMPLE_CLOCK, SERVICE_WATCH,
};
use super::*;

fn run_cli(args: &[&str]) -> Vec<u8> {
    let args: Vec<String> = args.iter().copied().map(String::from).collect();
    let mut out = Vec::new();
    demo::run(&args, &mut out).unwrap();
    assert_eq!(out.last(), Some(&b'\n'));
    out
}

fn assert_cli_err(args: &[&str]) {
    let args: Vec<String> = args.iter().copied().map(String::from).collect();
    let mut out = Vec::new();
    assert!(demo::run(&args, &mut out).is_err(), "{args:?}");
    assert!(out.is_empty(), "{args:?}");
}

fn known_empty(from: i64, until: i64, service: &str) -> Value {
    json!({
        "from_ms": from,
        "until_ms": until,
        "status": "known_empty",
        "service_uid": service,
        "inferred_via": "endpoint_slice"
    })
}

fn witnessed_readiness(pod: &str, readiness: &str, id: SeriesId, at: i64) -> Value {
    json!({
        "pod_uid": pod,
        "readiness": readiness,
        "evidence": "witnessed",
        "series_id": id,
        "timestamp_ms": at
    })
}

fn missing_readiness(pod: &str, readiness: &str) -> Value {
    json!({
        "pod_uid": pod,
        "readiness": readiness,
        "evidence": "no_committed_sample"
    })
}

/// Remove the Watch-only per-candidate `readiness` extension and verify every
/// segment uses only the expected schema keys so the remainder matches
/// `Capture::read` field for field.
fn strip_readiness(report: &Value) -> Value {
    let mut stripped = report.clone();
    for segment in stripped["segments"].as_array_mut().unwrap() {
        let status = segment["status"].as_str().unwrap();
        if status == "candidates" {
            for node in segment["nodes"].as_array_mut().unwrap() {
                for pod in node["pods"].as_array_mut().unwrap() {
                    let map = pod.as_object_mut().unwrap();
                    let readiness = map
                        .remove("readiness")
                        .expect("candidate pod must include readiness");
                    assert!(
                        matches!(readiness.as_str(), Some("ready" | "unready" | "unknown")),
                        "unexpected readiness value: {readiness}"
                    );
                }
            }
        } else {
            assert!(
                segment.get("readiness").is_none(),
                "non-candidate segment must not carry readiness: {segment}"
            );
        }
    }
    stripped
}

fn assert_no_private_or_speculative_tokens(bytes: &[u8]) {
    let text = std::str::from_utf8(bytes).unwrap();
    for forbidden in [
        "checkout-reader",
        "checkout-pod",
        "192.0.2.8",
        "slice-a",
        "slice-b",
        "deployment-a",
        "rs-a",
        "serving",
        "terminating",
        "coverage_gaps",
        "ready_candidates",
        "no_ready_candidates",
        "traffic",
        "health",
    ] {
        assert!(!text.contains(forbidden), "unexpected token: {forbidden}");
    }
}

fn assert_write_denied(
    capture: &WatchCapture<'_, '_>,
    caller: Principal<'_>,
    auth: &Grant<'_>,
    pool: &Pool,
    bounds: (i64, i64),
    expected: ContextError,
) {
    assert_eq!(capture.read(caller, auth, pool, bounds, MAX), Err(expected));
    let mut out = Vec::new();
    assert!(write_read(capture, caller, auth, pool, bounds, &mut out).is_err());
    assert!(out.is_empty());
}

#[test]
fn watch_example_matches_direct_watch_read_and_separates_all_lifecycle_states() {
    let raw_services: Vec<Value> = serde_json::from_slice(SERVICE_WATCH).unwrap();
    assert_eq!(
        raw_services[0]["watch"][2]["endpoint_slices"]["continuous"],
        json!(false)
    );
    assert!(
        raw_services[0]["endpoint_slices"]["list"]["items"][0]["endpoints"][0]
            .get("conditions")
            .is_none()
    );
    assert_eq!(
        raw_services[1]["endpoint_slices"]["list"]["items"][0]["endpoints"][0]["conditions"]
            ["ready"],
        json!(false)
    );
    assert_eq!(
        raw_services[1]["watch"][1]["endpoint_slices"]["events"][0]["object"]["endpoints"],
        json!([])
    );

    let (root, mut pool, id) = setup();
    let direct_capture = Capture::import_watch(
        Export {
            source: Source {
                owner: OWNER,
                issuer: ISSUER,
            },
            sample_clock: SAMPLE_CLOCK,
            bytes: SERVICE_WATCH,
        },
        Export {
            source: Source {
                owner: OWNER,
                issuer: ISSUER,
            },
            sample_clock: SAMPLE_CLOCK,
            bytes: POD_WATCH,
        },
        Limits::MAX,
    )
    .unwrap();
    let auth = watch_grant().unwrap();
    let raw_bytes = direct_capture
        .read(CALLER, &auth, &pool, 8, 42, MAX)
        .unwrap();
    let raw_report: Value = serde_json::from_slice(&raw_bytes).unwrap();

    let enriched = import_watch_example()
        .unwrap()
        .read(CALLER, &auth, &pool, (8, 42), MAX)
        .unwrap();
    assert_eq!(run_cli(&["--enable", "--watch-example"]), enriched);
    assert_eq!(
        run_cli(&["--enable", "--watch-example", "8", "42"]),
        enriched
    );
    assert_no_private_or_speculative_tokens(&enriched);

    let report: Value = serde_json::from_slice(&enriched).unwrap();
    assert_eq!(strip_readiness(&report), raw_report);
    assert_eq!(
        report,
        json!({
            "scope": OWNER.scope,
            "cluster": "east",
            "namespace": "prod",
            "tablet": TABLET,
            "watermark": ReadWatermark::new(Epoch::FIRST, TabletSeq::FIRST),
            "service": "checkout",
            "tcp_vip": "10.96.0.42:80",
            "metric": "http_requests_total",
            "segments": [
                unknown(8, 16),
                candidates(
                    16,
                    20,
                    "svc-a",
                    &[node("node-a", &[witnessed_readiness("pod-a", "unknown", id, 19)])]
                ),
                unknown(20, 30),
                candidates(
                    30,
                    33,
                    "svc-b",
                    &[node("node-a", &[witnessed_readiness("pod-b", "unready", id, 30)])]
                ),
                unknown(33, 37),
                known_empty(37, 40, "svc-b"),
                unknown(40, 42)
            ]
        })
    );

    let parts = pool.sim_step_checkpoint_l0().unwrap();
    assert!(!parts.is_empty());
    for part in parts {
        pool.sim_step_compact_l0_to_l1(part.part_id).unwrap();
    }
    drop(pool);
    let reopened = open(root.path()).unwrap();
    assert_eq!(
        import_watch_example()
            .unwrap()
            .read(CALLER, &auth, &reopened, (8, 42), MAX)
            .unwrap(),
        enriched
    );
}

#[test]
fn watch_example_short_windows_match_watch_read_without_bridging_gaps() {
    let (_root, pool, id) = setup();
    let raw_capture =
        Capture::import_watch(export(SERVICE_WATCH), export(POD_WATCH), Limits::MAX).unwrap();
    let watch_capture = import_watch_example().unwrap();
    let auth = watch_grant().unwrap();

    for (from, until, expected_segments) in [
        (
            16,
            20,
            json!([candidates(
                16,
                20,
                "svc-a",
                &[node(
                    "node-a",
                    &[witnessed_readiness("pod-a", "unknown", id, 19)]
                )]
            )]),
        ),
        (
            16,
            19,
            json!([candidates(
                16,
                19,
                "svc-a",
                &[node("node-a", &[missing_readiness("pod-a", "unknown")])]
            )]),
        ),
        (
            19,
            31,
            json!([
                candidates(
                    19,
                    20,
                    "svc-a",
                    &[node(
                        "node-a",
                        &[witnessed_readiness("pod-a", "unknown", id, 19)]
                    )]
                ),
                unknown(20, 30),
                candidates(
                    30,
                    31,
                    "svc-b",
                    &[node(
                        "node-a",
                        &[witnessed_readiness("pod-b", "unready", id, 30)]
                    )]
                )
            ]),
        ),
        (20, 30, json!([unknown(20, 30)])),
        (
            30,
            33,
            json!([candidates(
                30,
                33,
                "svc-b",
                &[node(
                    "node-a",
                    &[witnessed_readiness("pod-b", "unready", id, 30)]
                )]
            )]),
        ),
        (
            30,
            31,
            json!([candidates(
                30,
                31,
                "svc-b",
                &[node(
                    "node-a",
                    &[witnessed_readiness("pod-b", "unready", id, 30)]
                )]
            )]),
        ),
        (
            31,
            33,
            json!([candidates(
                31,
                33,
                "svc-b",
                &[node("node-a", &[missing_readiness("pod-b", "unready")])]
            )]),
        ),
        (
            33,
            40,
            json!([unknown(33, 37), known_empty(37, 40, "svc-b")]),
        ),
        (37, 40, json!([known_empty(37, 40, "svc-b")])),
    ] {
        let from_arg = from.to_string();
        let until_arg = until.to_string();
        let raw_bytes = raw_capture
            .read(CALLER, &auth, &pool, from, until, MAX)
            .unwrap();
        let raw_report: Value = serde_json::from_slice(&raw_bytes).unwrap();
        let direct = watch_capture
            .read(CALLER, &auth, &pool, (from, until), MAX)
            .unwrap();
        let cli = run_cli(&["--enable", "--watch-example", &from_arg, &until_arg]);
        assert_eq!(cli, direct, "[{from}, {until})");
        assert_no_private_or_speculative_tokens(&cli);
        let parsed: Value = serde_json::from_slice(&cli).unwrap();
        assert_eq!(strip_readiness(&parsed), raw_report, "[{from}, {until})");
        assert_eq!(parsed["segments"], expected_segments, "[{from}, {until})");
    }
}

#[test]
fn watch_example_readiness_handles_ready_contradictions_split_boundaries_and_budgets() {
    let (_root, pool, id) = setup();
    let auth = watch_grant().unwrap();

    // Explicit ready=true, contradictory serving/terminating flags, and missing
    // conditions are derived strictly from EndpointSlice conditions.
    for (conditions, expected_a) in [
        (Some(json!({"ready": true})), "ready"),
        (Some(json!({"ready": false})), "unready"),
        (Some(json!({"ready": true, "serving": false})), "unknown"),
        (Some(json!({"ready": true, "terminating": true})), "unknown"),
        (Some(json!({})), "unknown"),
        (None, "unknown"),
    ] {
        let mut services: Vec<Value> = serde_json::from_slice(SERVICE_WATCH).unwrap();
        let endpoint = &mut services[0]["endpoint_slices"]["list"]["items"][0]["endpoints"][0];
        if let Some(cond) = conditions {
            endpoint["conditions"] = cond;
        } else {
            endpoint.as_object_mut().unwrap().remove("conditions");
        }
        let service_bytes = serde_json::to_vec(&services).unwrap();
        let raw_capture =
            Capture::import_watch(export(&service_bytes), export(POD_WATCH), Limits::MAX).unwrap();
        let watch_capture =
            WatchCapture::import(export(&service_bytes), export(POD_WATCH), Limits::MAX).unwrap();

        let raw_report: Value =
            serde_json::from_slice(&raw_capture.read(CALLER, &auth, &pool, 8, 42, MAX).unwrap())
                .unwrap();
        let enriched_bytes = watch_capture
            .read(CALLER, &auth, &pool, (8, 42), MAX)
            .unwrap();
        assert_no_private_or_speculative_tokens(&enriched_bytes);
        let enriched: Value = serde_json::from_slice(&enriched_bytes).unwrap();
        assert_eq!(strip_readiness(&enriched), raw_report);
        assert_eq!(
            enriched["segments"][1]["nodes"][0]["pods"][0],
            witnessed_readiness("pod-a", expected_a, id, 19)
        );
        assert_eq!(
            enriched["segments"][3]["nodes"][0]["pods"][0],
            witnessed_readiness("pod-b", "unready", id, 30)
        );
    }

    // Two EndpointSlices disagreeing on readiness for the same Pod UID stay
    // conservatively unknown.
    let mut disagreeing: Vec<Value> = serde_json::from_slice(SERVICE_WATCH).unwrap();
    let items = disagreeing[0]["endpoint_slices"]["list"]["items"]
        .as_array_mut()
        .unwrap();
    items[0]["endpoints"][0]["conditions"] = json!({"ready": true});
    let mut second = items[0].clone();
    second["metadata"]["name"] = json!("checkout-2");
    second["metadata"]["uid"] = json!("slice-a-2");
    second["endpoints"][0]["conditions"] = json!({"ready": false});
    items.push(second);
    let disagreeing_bytes = serde_json::to_vec(&disagreeing).unwrap();
    let disagreeing_capture =
        WatchCapture::import(export(&disagreeing_bytes), export(POD_WATCH), Limits::MAX).unwrap();
    let disagreeing_report: Value = serde_json::from_slice(
        &disagreeing_capture
            .read(CALLER, &auth, &pool, (16, 20), MAX)
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        disagreeing_report["segments"][0]["nodes"][0]["pods"][0],
        witnessed_readiness("pod-a", "unknown", id, 19)
    );

    // Adjacent Pod placement cuts [10, 15) and [15, 20) stay split in
    // Capture::read while availability::summarize coalesces them into [10, 20).
    // Effective intersection attaches readiness accurately to both halves.
    let mut split_services: Vec<Value> = serde_json::from_slice(SERVICE_WATCH).unwrap();
    split_services.truncate(1);
    split_services[0]["endpoint_slices"]["list"]["items"][0]["endpoints"][0]["conditions"] =
        json!({"ready": false});
    let mut split_pods: Vec<Value> = serde_json::from_slice(POD_WATCH).unwrap();
    split_pods[0]["watch"] = json!([
        {"continuous": true, "through_ms": 15, "observed_ms": 15, "events": []},
        {"continuous": true, "through_ms": 20, "observed_ms": 20, "events": []}
    ]);
    let split_service_bytes = serde_json::to_vec(&split_services).unwrap();
    let split_pod_bytes = serde_json::to_vec(&split_pods).unwrap();
    let split_raw = Capture::import_watch(
        export(&split_service_bytes),
        export(&split_pod_bytes),
        Limits::MAX,
    )
    .unwrap();
    let split_watch = WatchCapture::import(
        export(&split_service_bytes),
        export(&split_pod_bytes),
        Limits::MAX,
    )
    .unwrap();
    let split_raw_report: Value =
        serde_json::from_slice(&split_raw.read(CALLER, &auth, &pool, 8, 22, MAX).unwrap()).unwrap();
    let split_enriched: Value = serde_json::from_slice(
        &split_watch
            .read(CALLER, &auth, &pool, (8, 22), MAX)
            .unwrap(),
    )
    .unwrap();
    assert_eq!(strip_readiness(&split_enriched), split_raw_report);
    assert_eq!(
        split_enriched["segments"],
        json!([
            unknown(8, 10),
            candidates(
                10,
                15,
                "svc-a",
                &[node(
                    "node-a",
                    &[witnessed_readiness("pod-a", "unready", id, 10)]
                )]
            ),
            candidates(
                15,
                20,
                "svc-a",
                &[node(
                    "node-a",
                    &[witnessed_readiness("pod-a", "unready", id, 19)]
                )]
            ),
            unknown(20, 22)
        ])
    );

    // Conflicting readiness conditions for the same immutable EndpointSlice
    // (uid, resourceVersion) fail closed with no stdout even when Capture::read
    // ignores conditions.
    let mut conflicting: Vec<Value> = serde_json::from_slice(SERVICE_WATCH).unwrap();
    let mut mutated_slice = conflicting[0]["endpoint_slices"]["list"]["items"][0].clone();
    mutated_slice["apiVersion"] = json!("discovery.k8s.io/v1");
    mutated_slice["kind"] = json!("EndpointSlice");
    mutated_slice["endpoints"][0]["conditions"] = json!({"ready": true});
    conflicting[0]["watch"][2]["endpoint_slices"]["events"] =
        json!([{"type": "MODIFIED", "object": mutated_slice}]);
    let conflicting_bytes = serde_json::to_vec(&conflicting).unwrap();
    let conflicting_capture =
        WatchCapture::import(export(&conflicting_bytes), export(POD_WATCH), Limits::MAX).unwrap();
    assert_write_denied(
        &conflicting_capture,
        CALLER,
        &auth,
        &pool,
        (8, 42),
        ContextError::ConflictingHistory,
    );

    // Tight output byte and timeout budgets fail closed before writing output.
    let raw_capture =
        Capture::import_watch(export(SERVICE_WATCH), export(POD_WATCH), Limits::MAX).unwrap();
    let watch_capture = import_watch_example().unwrap();
    let raw_30_33 = raw_capture.read(CALLER, &auth, &pool, 30, 33, MAX).unwrap();
    let enriched_30_33 = watch_capture
        .read(CALLER, &auth, &pool, (30, 33), MAX)
        .unwrap();
    assert!(enriched_30_33.len() > raw_30_33.len());
    assert_eq!(
        watch_capture.read(
            CALLER,
            &auth,
            &pool,
            (30, 33),
            Budget {
                max_output_bytes: enriched_30_33.len(),
                ..MAX
            }
        ),
        Ok(enriched_30_33.clone())
    );
    assert_eq!(
        watch_capture.read(
            CALLER,
            &auth,
            &pool,
            (30, 33),
            Budget {
                max_output_bytes: raw_30_33.len(),
                ..MAX
            }
        ),
        Err(ContextError::Budget(Limit::OutputBytes))
    );
    assert_eq!(
        watch_capture.read(
            CALLER,
            &auth,
            &pool,
            (30, 33),
            Budget {
                timeout: Duration::ZERO,
                ..MAX
            }
        ),
        Err(ContextError::Budget(Limit::Timeout))
    );
}

#[test]
fn watch_example_rejects_wrong_grant_revocation_and_self_authorization_without_output() {
    let (_root, pool, _) = setup();
    let capture = import_watch_example().unwrap();
    let base = watch_grant().unwrap();

    for wrong_caller in [
        Principal {
            subject: "other",
            ..CALLER
        },
        Principal {
            subject: " ",
            ..CALLER
        },
    ] {
        assert_write_denied(
            &capture,
            wrong_caller,
            &base,
            &pool,
            (8, 42),
            ContextError::Forbidden,
        );
    }

    for foreign_owner in [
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
        let mut foreign = watch_grant().unwrap();
        foreign.principal.owner = foreign_owner;
        assert_write_denied(
            &capture,
            foreign.principal,
            &foreign,
            &pool,
            (8, 42),
            ContextError::Forbidden,
        );
    }

    let mut wrong_node = watch_grant().unwrap();
    wrong_node
        .generations
        .insert("svc-b", BTreeSet::from([("pod-b", "node-b")]));
    assert_write_denied(
        &capture,
        CALLER,
        &wrong_node,
        &pool,
        (8, 42),
        ContextError::Forbidden,
    );

    let mut swapped_pods = watch_grant().unwrap();
    swapped_pods.generations = BTreeMap::from([
        ("svc-a", BTreeSet::from([("pod-b", "node-a")])),
        ("svc-b", BTreeSet::from([("pod-a", "node-a")])),
    ]);
    assert_write_denied(
        &capture,
        CALLER,
        &swapped_pods,
        &pool,
        (8, 42),
        ContextError::Forbidden,
    );

    // Revoking svc-b rejects the full window and known-empty slice without any
    // partial stdout from the authorized svc-a prefix.
    let mut revoked_b = watch_grant().unwrap();
    revoked_b.generations.remove("svc-b");
    for bounds in [(8, 42), (30, 33), (37, 40)] {
        assert_write_denied(
            &capture,
            CALLER,
            &revoked_b,
            &pool,
            bounds,
            ContextError::Forbidden,
        );
    }
    let mut only_a_out = Vec::new();
    write_read(
        &capture,
        CALLER,
        &revoked_b,
        &pool,
        (16, 20),
        &mut only_a_out,
    )
    .unwrap();
    let only_a: Value = serde_json::from_slice(&only_a_out).unwrap();
    assert_eq!(only_a["segments"][0]["service_uid"], "svc-a");
    assert_eq!(
        only_a["segments"][0]["nodes"][0]["pods"][0]["readiness"],
        "unknown"
    );

    // Revoking pod-b from svc-b keeps known_empty authorized while rejecting
    // candidate windows that require pod-b.
    let mut revoked_pod_b = watch_grant().unwrap();
    revoked_pod_b.generations.get_mut("svc-b").unwrap().clear();
    for bounds in [(8, 42), (30, 40)] {
        assert_write_denied(
            &capture,
            CALLER,
            &revoked_pod_b,
            &pool,
            bounds,
            ContextError::Forbidden,
        );
    }
    let mut empty_out = Vec::new();
    write_read(
        &capture,
        CALLER,
        &revoked_pod_b,
        &pool,
        (37, 40),
        &mut empty_out,
    )
    .unwrap();
    let empty_report: Value = serde_json::from_slice(&empty_out).unwrap();
    assert_eq!(
        empty_report["segments"],
        json!([known_empty(37, 40, "svc-b")])
    );

    let mut empty_grant = watch_grant().unwrap();
    empty_grant.generations.clear();
    assert_write_denied(
        &capture,
        CALLER,
        &empty_grant,
        &pool,
        (20, 30),
        ContextError::Forbidden,
    );

    let mut wrong_service = watch_grant().unwrap();
    wrong_service.service = "other";
    assert_write_denied(
        &capture,
        CALLER,
        &wrong_service,
        &pool,
        (8, 42),
        ContextError::Forbidden,
    );

    let mut bad_metric = watch_grant().unwrap();
    bad_metric.metric = "";
    assert_write_denied(
        &capture,
        CALLER,
        &bad_metric,
        &pool,
        (8, 42),
        ContextError::InvalidInput,
    );

    let mut narrowed = watch_grant().unwrap();
    narrowed.window = TimeRange::half_open(16, 33).unwrap();
    assert_write_denied(
        &capture,
        CALLER,
        &narrowed,
        &pool,
        (8, 42),
        ContextError::Forbidden,
    );

    // Introducing a new Service UID inside the capture cannot self-authorize
    // against the fixed host grant.
    let mut extra_generation: Vec<Value> = serde_json::from_slice(SERVICE_WATCH).unwrap();
    extra_generation[1]["services"]["list"]["items"][0]["metadata"]["uid"] = json!("svc-c");
    extra_generation[1]["endpoint_slices"]["list"]["items"][0]["metadata"]["ownerReferences"][0]
        ["uid"] = json!("svc-c");
    extra_generation[1]["watch"][1]["endpoint_slices"]["events"][0]["object"]["metadata"]
        ["ownerReferences"][0]["uid"] = json!("svc-c");
    let extra_bytes = serde_json::to_vec(&extra_generation).unwrap();
    let extra_capture =
        WatchCapture::import(export(&extra_bytes), export(POD_WATCH), Limits::MAX).unwrap();
    for bounds in [(8, 42), (30, 33), (37, 40)] {
        assert_write_denied(
            &extra_capture,
            CALLER,
            &base,
            &pool,
            bounds,
            ContextError::Forbidden,
        );
    }

    // Mismatched host issuer, sample clock or tampered capture issuer fails
    // closed during import.
    let mut mismatched_issuer = export(POD_WATCH);
    mismatched_issuer.source.issuer = "other";
    assert!(matches!(
        WatchCapture::import(export(SERVICE_WATCH), mismatched_issuer, Limits::MAX),
        Err(ContextError::Forbidden)
    ));
    let mut mismatched_clock = export(POD_WATCH);
    mismatched_clock.sample_clock = "other-clock";
    assert!(matches!(
        WatchCapture::import(export(SERVICE_WATCH), mismatched_clock, Limits::MAX),
        Err(ContextError::Forbidden)
    ));
    let mut untrusted: Vec<Value> = serde_json::from_slice(SERVICE_WATCH).unwrap();
    untrusted[1]["services"]["issuer"] = json!("untrusted");
    let untrusted_bytes = serde_json::to_vec(&untrusted).unwrap();
    assert!(matches!(
        WatchCapture::import(export(&untrusted_bytes), export(POD_WATCH), Limits::MAX),
        Err(ContextError::Forbidden)
    ));
}

#[test]
fn watch_example_cli_rejects_bad_flags_and_illegal_ranges_without_stdout() {
    for invalid in [
        &[][..],
        &["--watch-example"][..],
        &["--watch-example", "8", "42"][..],
        &["--watch-example", "--enable"][..],
        &["--watch-example", "--enable", "8", "42"][..],
        &["--enable", "--unknown"][..],
        &["--enable", "--unknown", "8", "42"][..],
        &["--enable", "--watch-example", "8"][..],
        &["--enable", "--watch-example", "--watch-example"][..],
        &["--enable", "--watch-example", "8", "42", "extra"][..],
        &["--enable", "8", "42", "--watch-example"][..],
        &["--enable", "--watch-example", "not-a-number", "42"][..],
        &["--enable", "--watch-example", "8", "not-a-number"][..],
        &["--enable", "--watch-example", "19", "19"][..],
        &["--enable", "--watch-example", "31", "19"][..],
        &["--enable", "--watch-example", "42", "8"][..],
        &["--enable", "--watch-example", "7", "42"][..],
        &["--enable", "--watch-example", "8", "43"][..],
        &["--enable", "--watch-example", "-1", "42"][..],
        &["--enable", "--watch-example", "0", "8"][..],
        &["--enable", "--watch-example", "42", "50"][..],
    ] {
        assert_cli_err(invalid);
    }
}

#[test]
fn snapshot_cli_command_stays_preserved_and_distinct_from_watch_example() {
    let (_root, pool, id) = setup();
    let snapshot = Capture::import(OWNER, SERVICES, PODS).unwrap();
    let snapshot_auth = grant().unwrap();

    let expected_full = snapshot
        .read(CALLER, &snapshot_auth, &pool, 8, 42, MAX)
        .unwrap();
    let cli_default = run_cli(&["--enable"]);
    let cli_full = run_cli(&["--enable", "8", "42"]);
    assert_eq!(cli_default, expected_full);
    assert_eq!(cli_full, expected_full);
    assert!(!std::str::from_utf8(&cli_full)
        .unwrap()
        .contains("readiness"));

    let expected_short = snapshot
        .read(CALLER, &snapshot_auth, &pool, 19, 31, MAX)
        .unwrap();
    assert_eq!(run_cli(&["--enable", "19", "31"]), expected_short);

    let snapshot_report: Value = serde_json::from_slice(&cli_full).unwrap();
    assert_eq!(
        snapshot_report["segments"],
        json!([
            unknown(8, 10),
            candidates(
                10,
                20,
                "service-1",
                &[node("node-a", &[witnessed("pod-a", id, 10)])]
            ),
            unknown(20, 30),
            candidates(
                30,
                40,
                "service-1",
                &[node("node-b", &[witnessed("pod-b", id, 30)])]
            ),
            unknown(40, 42)
        ])
    );

    let watch_bytes = run_cli(&["--enable", "--watch-example", "8", "42"]);
    assert_ne!(watch_bytes, cli_full);
    let watch_report: Value = serde_json::from_slice(&watch_bytes).unwrap();
    assert_eq!(watch_report["segments"].as_array().unwrap().len(), 7);
    assert_eq!(
        watch_report["segments"][3]["nodes"][0]["pods"][0]["readiness"],
        "unready"
    );
}
