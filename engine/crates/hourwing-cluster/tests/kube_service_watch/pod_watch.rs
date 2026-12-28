// SPDX-License-Identifier: Apache-2.0
//! Regression tests for the explicit `--pod-watch SAMPLE_CLOCK` mode in
//! `kube_service_watch`, exercising `import_watch_history`, `import_watch`,
//! `ServiceHistory::query`, `availability::summarize`, and `compare::compare`.

use super::*;
use demo::pod_watch::{self, Export, Limits as WatchLimits};
use std::fs;
use std::time::Duration;

const POD_WATCH: &[u8] = include_bytes!("../../examples/kube_entity_watch/capture.json");
const POD_WATCH_PATH: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/examples/kube_entity_watch/capture.json"
);
const SAMPLE_CLOCK: &str = "tablet-ms";

fn export(bytes: &[u8]) -> Export<'static, '_> {
    Export {
        source: SOURCE,
        sample_clock: SAMPLE_CLOCK,
        bytes,
    }
}

fn pod_watch_args(extra_flags: &[&str], file: &str) -> Vec<String> {
    let mut out = vec!["--enable".into()];
    out.extend(extra_flags.iter().map(|s| (*s).to_owned()));
    out.extend(
        ["local", "2", "east", "prod", VIP, "8", "42", file]
            .into_iter()
            .map(String::from),
    );
    out
}

fn pod_watch_capture() -> Vec<Value> {
    serde_json::from_slice(POD_WATCH).unwrap()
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

fn run_cli(cli_args: &[String], stdin: &[u8]) -> Value {
    let mut out = Vec::new();
    demo::run(cli_args, stdin, &mut out).unwrap();
    assert_eq!(out.last(), Some(&b'\n'));
    serde_json::from_slice(&out).unwrap()
}

fn assert_cli_err(cli_args: &[String], stdin: &[u8]) -> String {
    let mut out = Vec::new();
    let err = demo::run(cli_args, stdin, &mut out).unwrap_err();
    assert!(out.is_empty(), "failed run must not emit a prefix");
    err.to_string()
}

#[test]
fn bundled_watches_verify_all_intervals_across_lookup_availability_compare_and_preserve_snapshots()
{
    let lookup_cli = run_cli(
        &pod_watch_args(&["--pod-watch", SAMPLE_CLOCK], POD_WATCH_PATH),
        CAPTURE,
    );
    let lookup_api_bytes = pod_watch::lookup(
        export(CAPTURE),
        export(POD_WATCH),
        query(8, 42),
        WatchLimits::MAX,
    )
    .unwrap();
    assert_eq!(lookup_api_bytes.last(), Some(&b'\n'));
    let lookup_api: Value = serde_json::from_slice(&lookup_api_bytes).unwrap();
    assert_eq!(lookup_cli, lookup_api);
    assert_eq!(
        lookup_cli,
        json!({
            "scope": 2,
            "cluster": "east",
            "namespace": "prod",
            "vip": VIP,
            "protocol": "TCP",
            "segments": [
                unknown(8, 16),
                original(16, 20),
                unknown(20, 30),
                known(30, 33, "svc-b", "slice-b", Some("pod-b")),
                unknown(33, 37),
                known(37, 40, "svc-b", "slice-b", None),
                unknown(40, 42)
            ]
        })
    );

    // Availability mode via both flag orders and API: [16, 20) undecidable,
    // [20, 30) gap, [30, 33) unready, [33, 37) unknown, [37, 40) empty set.
    let avail_cli = run_cli(
        &pod_watch_args(
            &["--pod-watch", SAMPLE_CLOCK, "--availability"],
            POD_WATCH_PATH,
        ),
        CAPTURE,
    );
    let avail_reordered = run_cli(
        &pod_watch_args(
            &["--availability", "--pod-watch", SAMPLE_CLOCK],
            POD_WATCH_PATH,
        ),
        CAPTURE,
    );
    let avail_api_bytes = pod_watch::availability_report(
        export(CAPTURE),
        export(POD_WATCH),
        query(8, 42),
        WatchLimits::MAX,
    )
    .unwrap();
    assert_eq!(avail_api_bytes.last(), Some(&b'\n'));
    let avail_api: Value = serde_json::from_slice(&avail_api_bytes).unwrap();
    assert_eq!(avail_cli, avail_api);
    assert_eq!(avail_reordered, avail_api);

    let pod_a = backend("checkout-pod", "pod-a", "192.0.2.8:8080");
    let pod_b = backend("checkout-pod", "pod-b", "192.0.2.8:8080");
    assert_eq!(
        avail_cli,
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
                    "observed_ms": 4,
                    "ready_candidates_ms": 0,
                    "no_ready_candidates_ms": 0,
                    "longest_no_ready_candidates": null,
                    "undecidable_ms": 4,
                    "segments": [
                        {
                            "from_ms": 16,
                            "until_ms": 20,
                            "duration_ms": 4,
                            "status": "undecidable",
                            "inferred_via": "endpoint_slice",
                            "slice_uids": ["slice-a"],
                            "ready_backends": [],
                            "unready_backends": [],
                            "unknown_readiness_backends": [pod_a]
                        }
                    ],
                    "no_ready_intervals": [],
                    "undecidable_intervals": [interval(16, 20)]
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
            "coverage_gaps_ms": 24,
            "longest_coverage_gap": interval(20, 30),
            "coverage_gaps": [gap(8, 16), gap(20, 30), gap(33, 37), gap(40, 42)]
        })
    );
    // Unready/empty EndpointSlice statuses are candidate readiness only, never
    // claimed as actual traffic loss or client-observed disconnection.
    let avail_text = std::str::from_utf8(&avail_api_bytes).unwrap();
    for forbidden in ["traffic", "outage", "disconnect"] {
        assert!(
            !avail_text.contains(forbidden),
            "unexpected token: {forbidden}"
        );
    }

    // Compare mode via both flag orders and API at split 25 and split 31.
    let cmp_cli = run_cli(
        &pod_watch_args(
            &["--pod-watch", SAMPLE_CLOCK, "--compare", "25"],
            POD_WATCH_PATH,
        ),
        CAPTURE,
    );
    let cmp_reordered = run_cli(
        &pod_watch_args(
            &["--compare", "25", "--pod-watch", SAMPLE_CLOCK],
            POD_WATCH_PATH,
        ),
        CAPTURE,
    );
    let cmp_api_bytes = pod_watch::compare_report(
        export(CAPTURE),
        export(POD_WATCH),
        query(8, 42),
        25,
        WatchLimits::MAX,
    )
    .unwrap();
    assert_eq!(cmp_api_bytes.last(), Some(&b'\n'));
    let cmp_api: Value = serde_json::from_slice(&cmp_api_bytes).unwrap();
    assert_eq!(cmp_cli, cmp_api);
    assert_eq!(cmp_reordered, cmp_api);
    assert_eq!(
        cmp_cli,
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
                "observed_ms": 4,
                "ready_candidates_ms": 0,
                "no_ready_candidates_ms": 0,
                "undecidable_ms": 4,
                "coverage_gaps_ms": 13,
                "longest_coverage_gap": interval(8, 16),
                "coverage_gaps": [gap(8, 16), gap(20, 25)]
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
                "observed_ms": 2,
                "ready_candidates_ms": 0,
                "no_ready_candidates_ms": 6,
                "undecidable_ms": -4,
                "coverage_gaps_ms": -2,
                "longest_coverage_gap_ms": -3
            },
            "services": [
                {
                    "service_uid": "svc-a",
                    "service": "checkout",
                    "observed_in": "before_only",
                    "before": {
                        "observed_ms": 4,
                        "ready_candidates_ms": 0,
                        "no_ready_candidates_ms": 0,
                        "longest_no_ready_candidates": null,
                        "undecidable_ms": 4,
                        "no_ready_intervals": [],
                        "undecidable_intervals": [interval(16, 20)]
                    },
                    "after": empty_service_window(),
                    "delta": {
                        "observed_ms": -4,
                        "ready_candidates_ms": 0,
                        "no_ready_candidates_ms": 0,
                        "longest_no_ready_candidates_ms": 0,
                        "undecidable_ms": -4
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

    let split_31: Value = serde_json::from_slice(
        &pod_watch::compare_report(
            export(CAPTURE),
            export(POD_WATCH),
            query(8, 42),
            31,
            WatchLimits::MAX,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(split_31["services"][1]["observed_in"], "both");
    assert_eq!(
        split_31["services"][1]["before"]["longest_no_ready_candidates"],
        interval(30, 31)
    );
    assert_eq!(
        split_31["services"][1]["after"]["longest_no_ready_candidates"],
        interval(37, 40)
    );
    assert_eq!(
        split_31["services"][1]["delta"]["longest_no_ready_candidates_ms"],
        2
    );

    // Existing snapshot mode remains unchanged and still covers [10, 20).
    let snap_lookup = run_cli(&args(), CAPTURE);
    assert_eq!(snap_lookup["segments"][1], original(10, 20));
    let mut snap_avail_args = args();
    snap_avail_args.insert(1, "--availability".into());
    let snap_avail = run_cli(&snap_avail_args, CAPTURE);
    assert_eq!(snap_avail["services"][0]["observed_ms"], 10);
    let mut snap_cmp_args = args();
    snap_cmp_args.insert(1, "--compare".into());
    snap_cmp_args.insert(2, "25".into());
    let snap_cmp = run_cli(&snap_cmp_args, CAPTURE);
    assert_eq!(snap_cmp["before"]["observed_ms"], 10);
}

#[test]
fn pod_watch_gaps_unconfirmed_bindings_stale_uids_and_extra_objects_stay_isolated() {
    // Losing confirmed binding for pod-b removes [30, 33) while preserving
    // [16, 20) and witnessed empty [37, 40) (which needs no Pod placement).
    let mut no_bind_b = pod_watch_capture();
    no_bind_b[0]["watch"][2]["confirmed_bindings"] = json!([]);
    let no_bind_bytes = serde_json::to_vec(&no_bind_b).unwrap();
    let report: Value = serde_json::from_slice(
        &pod_watch::lookup(
            export(CAPTURE),
            export(&no_bind_bytes),
            query(8, 42),
            WatchLimits::MAX,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(
        report["segments"],
        json!([
            unknown(8, 16),
            original(16, 20),
            unknown(20, 37),
            known(37, 40, "svc-b", "slice-b", None),
            unknown(40, 42)
        ])
    );

    // Pod watch disconnect stops later Pod placement coverage without bridging.
    let mut disconnected = pod_watch_capture();
    disconnected[0]["watch"][3]["continuous"] = json!(false);
    let disc_bytes = serde_json::to_vec(&disconnected).unwrap();
    let disc_avail: Value = serde_json::from_slice(
        &pod_watch::availability_report(
            export(CAPTURE),
            export(&disc_bytes),
            query(8, 42),
            WatchLimits::MAX,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(disc_avail["services"][1]["observed_ms"], 3);
    assert_eq!(
        disc_avail["services"][1]["no_ready_intervals"],
        json!([interval(37, 40)])
    );
    assert_eq!(disc_avail["coverage_gaps_ms"], 27);

    // A stale Pod UID reusing the same IP cannot match after generation change.
    let mut stale = capture();
    stale[1]["endpoint_slices"]["list"]["items"][0]["endpoints"][0]["targetRef"]["uid"] =
        json!("pod-a");
    let stale_bytes = serde_json::to_vec(&stale).unwrap();
    let stale_lookup: Value = serde_json::from_slice(
        &pod_watch::lookup(
            export(&stale_bytes),
            export(POD_WATCH),
            query(30, 33),
            WatchLimits::MAX,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(stale_lookup["segments"], json!([unknown(30, 33)]));

    // Explicit ready: true on svc-a proves ready_candidates on [16, 20) while
    // svc-b stays no_ready_candidates on [30, 33) (unready) and [37, 40) (empty).
    let mut ready_a = capture();
    ready_a[0]["endpoint_slices"]["list"]["items"][0]["endpoints"][0]["conditions"] =
        json!({"ready": true, "serving": true, "terminating": false});
    let ready_a_bytes = serde_json::to_vec(&ready_a).unwrap();
    let ready_avail: Value = serde_json::from_slice(
        &pod_watch::availability_report(
            export(&ready_a_bytes),
            export(POD_WATCH),
            query(8, 42),
            WatchLimits::MAX,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(ready_avail["services"][0]["service_uid"], "svc-a");
    assert_eq!(ready_avail["services"][0]["ready_candidates_ms"], 4);
    assert_eq!(ready_avail["services"][0]["no_ready_candidates_ms"], 0);
    assert_eq!(ready_avail["services"][0]["undecidable_ms"], 0);
    assert_eq!(ready_avail["services"][1]["service_uid"], "svc-b");
    assert_eq!(ready_avail["services"][1]["ready_candidates_ms"], 0);
    assert_eq!(ready_avail["services"][1]["no_ready_candidates_ms"], 6);
    assert_eq!(ready_avail["coverage_gaps_ms"], 24);

    // Extra unrelated certified Pod in Pod watch and extra unrelated Service in
    // Service watch never leak into lookup, availability, or compare output.
    let mut extra_pods = pod_watch_capture();
    let mut bystander_pod = extra_pods[0]["lists"][0]["items"][0].clone();
    bystander_pod["metadata"]["name"] = json!("bystander-pod");
    bystander_pod["metadata"]["uid"] = json!("pod-bystander");
    bystander_pod["metadata"]["resourceVersion"] = json!("rv-bystander");
    bystander_pod["status"]["podIP"] = json!("192.0.2.99");
    extra_pods[0]["lists"][0]["items"]
        .as_array_mut()
        .unwrap()
        .push(bystander_pod);
    let mut bystander_binding = extra_pods[0]["confirmed_bindings"][0].clone();
    bystander_binding["metadata"]["name"] = json!("bystander-pod");
    bystander_binding["metadata"]["uid"] = json!("pod-bystander");
    extra_pods[0]["confirmed_bindings"]
        .as_array_mut()
        .unwrap()
        .push(bystander_binding);
    let extra_pod_bytes = serde_json::to_vec(&extra_pods).unwrap();

    let mut extra_svcs = capture();
    let mut bystander_svc = extra_svcs[0]["services"]["list"]["items"][0].clone();
    bystander_svc["metadata"]["name"] = json!("other-service");
    bystander_svc["metadata"]["uid"] = json!("svc-other");
    bystander_svc["metadata"]["resourceVersion"] = json!("rv-other");
    bystander_svc["spec"]["clusterIP"] = json!("10.96.0.99");
    extra_svcs[0]["services"]["list"]["items"]
        .as_array_mut()
        .unwrap()
        .push(bystander_svc);
    let extra_svc_bytes = serde_json::to_vec(&extra_svcs).unwrap();

    for bytes in [
        pod_watch::lookup(
            export(&extra_svc_bytes),
            export(&extra_pod_bytes),
            query(8, 42),
            WatchLimits::MAX,
        )
        .unwrap(),
        pod_watch::availability_report(
            export(&extra_svc_bytes),
            export(&extra_pod_bytes),
            query(8, 42),
            WatchLimits::MAX,
        )
        .unwrap(),
        pod_watch::compare_report(
            export(&extra_svc_bytes),
            export(&extra_pod_bytes),
            query(8, 42),
            25,
            WatchLimits::MAX,
        )
        .unwrap(),
    ] {
        let text = std::str::from_utf8(&bytes).unwrap();
        for forbidden in [
            "bystander-pod",
            "pod-bystander",
            "192.0.2.99",
            "other-service",
            "svc-other",
            "10.96.0.99",
            "checkout-rs",
            "deployment-a",
            "node-a",
        ] {
            assert!(
                !text.contains(forbidden),
                "leaked extra object: {forbidden}"
            );
        }
    }
}

#[test]
fn host_provenance_clock_scope_and_no_json_self_authorization_fail_closed() {
    let svc = export(CAPTURE);
    let pods = export(POD_WATCH);

    // Mismatched issuer, owner, or sample_clock between host exports fails with ScopeMismatch.
    let mismatch_cases = [
        Export {
            source: Source {
                issuer: "other-issuer",
                ..SOURCE
            },
            ..pods
        },
        Export {
            source: Source {
                owner: EntityScope {
                    scope: ScopeId(3),
                    ..SOURCE.owner
                },
                ..SOURCE
            },
            ..pods
        },
        Export {
            source: Source {
                owner: EntityScope {
                    cluster: Some("west"),
                    ..SOURCE.owner
                },
                ..SOURCE
            },
            ..pods
        },
        Export {
            source: Source {
                owner: EntityScope {
                    namespace: "dev",
                    ..SOURCE.owner
                },
                ..SOURCE
            },
            ..pods
        },
        Export {
            sample_clock: "other-clock",
            ..pods
        },
    ];
    for mismatched in mismatch_cases {
        assert_eq!(
            pod_watch::lookup(svc, mismatched, query(8, 42), WatchLimits::MAX),
            Err(EntityError::ScopeMismatch)
        );
        assert_eq!(
            pod_watch::availability_report(svc, mismatched, query(8, 42), WatchLimits::MAX),
            Err(EntityError::ScopeMismatch)
        );
        assert_eq!(
            pod_watch::compare_report(svc, mismatched, query(8, 42), 25, WatchLimits::MAX),
            Err(EntityError::ScopeMismatch)
        );
    }

    // Invalid/empty sample clock and reserved scopes fail with InvalidInput.
    for bad_clock in ["", "   ", "bad clock", "clock/1"] {
        let s = Export {
            sample_clock: bad_clock,
            ..svc
        };
        let p = Export {
            sample_clock: bad_clock,
            ..pods
        };
        assert_eq!(
            pod_watch::lookup(s, p, query(8, 42), WatchLimits::MAX),
            Err(EntityError::InvalidInput)
        );
    }
    for reserved in [ScopeId::DEFAULT, ScopeId::PLATFORM] {
        let reserved_source = Source {
            owner: EntityScope {
                scope: reserved,
                ..SOURCE.owner
            },
            ..SOURCE
        };
        let s = Export {
            source: reserved_source,
            ..svc
        };
        let p = Export {
            source: reserved_source,
            ..pods
        };
        assert_eq!(
            pod_watch::lookup(s, p, query(8, 42), WatchLimits::MAX),
            Err(EntityError::InvalidInput)
        );
    }

    // Foreign scope/namespace inside Pod watch JSON fails with ScopeMismatch.
    for (pointer, value) in [
        ("/scope", json!(3)),
        ("/cluster", json!("west")),
        ("/namespace", json!("dev")),
        ("/lists/0/items/0/metadata/namespace", json!("dev")),
        ("/confirmed_bindings/0/metadata/namespace", json!("dev")),
    ] {
        let mut foreign = pod_watch_capture();
        *foreign[0].pointer_mut(pointer).unwrap() = value;
        let bytes = serde_json::to_vec(&foreign).unwrap();
        assert_eq!(
            pod_watch::lookup(svc, export(&bytes), query(8, 42), WatchLimits::MAX),
            Err(EntityError::ScopeMismatch),
            "{pointer}"
        );
        assert_eq!(
            pod_watch::availability_report(svc, export(&bytes), query(8, 42), WatchLimits::MAX),
            Err(EntityError::ScopeMismatch),
            "{pointer}"
        );
        assert_eq!(
            pod_watch::compare_report(svc, export(&bytes), query(8, 42), 25, WatchLimits::MAX),
            Err(EntityError::ScopeMismatch),
            "{pointer}"
        );
    }

    // JSON cannot self-assert issuer or sample_clock in Pod watch (deny_unknown_fields).
    for extra_field in ["issuer", "sample_clock"] {
        let mut injected = pod_watch_capture();
        injected[0]
            .as_object_mut()
            .unwrap()
            .insert(extra_field.into(), json!("local"));
        let bytes = serde_json::to_vec(&injected).unwrap();
        assert_eq!(
            pod_watch::lookup(svc, export(&bytes), query(8, 42), WatchLimits::MAX),
            Err(EntityError::InvalidInput),
            "{extra_field}"
        );
    }
}

#[test]
fn budgets_prechecks_cli_validation_and_secret_redaction_fail_without_prefix() {
    let svc = export(CAPTURE);
    let pods = export(POD_WATCH);

    // Input, history, service-replay, query, output, and timeout budgets all fail closed.
    let oversized_svc = vec![b' '; MAX_INPUT_BYTES + 1];
    assert_eq!(
        pod_watch::lookup(export(&oversized_svc), pods, query(8, 42), WatchLimits::MAX),
        Err(EntityError::Budget)
    );
    let oversized_pods = vec![b' '; pod_watch::pods::MAX_INPUT_BYTES + 1];
    assert_eq!(
        pod_watch::lookup(svc, export(&oversized_pods), query(8, 42), WatchLimits::MAX),
        Err(EntityError::Budget)
    );
    assert_eq!(
        pod_watch::lookup(
            svc,
            pods,
            query(8, 42),
            WatchLimits {
                max_input_bytes: CAPTURE.len() + POD_WATCH.len() - 1,
                ..WatchLimits::MAX
            }
        ),
        Err(EntityError::Budget)
    );
    assert_eq!(
        pod_watch::lookup(
            svc,
            pods,
            query(8, 42),
            WatchLimits {
                max_history_bytes: 256,
                ..WatchLimits::MAX
            }
        ),
        Err(EntityError::Budget)
    );
    assert_eq!(
        pod_watch::lookup(
            svc,
            pods,
            query(8, 42),
            WatchLimits {
                service_limits: Limits {
                    max_objects: 1,
                    ..Limits::MAX
                },
                ..WatchLimits::MAX
            }
        ),
        Err(EntityError::Budget)
    );
    assert_eq!(
        pod_watch::lookup(
            svc,
            pods,
            query(8, 42),
            WatchLimits {
                query_budget: Budget {
                    max_items: 1,
                    ..Budget::MAX
                },
                ..WatchLimits::MAX
            }
        ),
        Err(EntityError::Budget)
    );
    assert_eq!(
        pod_watch::lookup(
            svc,
            pods,
            query(8, 42),
            WatchLimits {
                query_budget: Budget {
                    timeout: Duration::ZERO,
                    ..Budget::MAX
                },
                ..WatchLimits::MAX
            }
        ),
        Err(EntityError::Budget)
    );

    let full_lookup = pod_watch::lookup(svc, pods, query(8, 42), WatchLimits::MAX).unwrap();
    assert_eq!(
        pod_watch::lookup(
            svc,
            pods,
            query(8, 42),
            WatchLimits {
                max_output_bytes: full_lookup.len() - 1,
                ..WatchLimits::MAX
            }
        ),
        Err(EntityError::Budget)
    );
    let full_avail =
        pod_watch::availability_report(svc, pods, query(8, 42), WatchLimits::MAX).unwrap();
    assert_eq!(
        pod_watch::availability_report(
            svc,
            pods,
            query(8, 42),
            WatchLimits {
                max_output_bytes: full_avail.len() - 1,
                ..WatchLimits::MAX
            }
        ),
        Err(EntityError::Budget)
    );
    let full_cmp =
        pod_watch::compare_report(svc, pods, query(8, 42), 25, WatchLimits::MAX).unwrap();
    assert_eq!(
        pod_watch::compare_report(
            svc,
            pods,
            query(8, 42),
            25,
            WatchLimits {
                max_output_bytes: full_cmp.len() - 1,
                ..WatchLimits::MAX
            }
        ),
        Err(EntityError::Budget)
    );

    // Pre-checks reject invalid host/query/split args BEFORE reading files.
    let missing_file = "/nonexistent/hourwing-pod-watch-should-not-open.json";
    let err = assert_cli_err(
        &pod_watch_args(
            &["--pod-watch", SAMPLE_CLOCK, "--compare", "8"],
            missing_file,
        ),
        &oversized_svc,
    );
    assert_eq!(err, "invalid or unavailable offline evidence");

    let mut reserved_cli = pod_watch_args(&["--pod-watch", SAMPLE_CLOCK], missing_file);
    reserved_cli[4] = "0".into();
    assert_eq!(
        assert_cli_err(&reserved_cli, &oversized_svc),
        "invalid or unavailable offline evidence"
    );

    let mut zero_port_cli = pod_watch_args(&["--pod-watch", SAMPLE_CLOCK], missing_file);
    zero_port_cli[7] = "10.96.0.42:0".into();
    assert_eq!(
        assert_cli_err(&zero_port_cli, &oversized_svc),
        "invalid or unavailable offline evidence"
    );

    // CLI rejects missing/duplicate/conflicting flags, missing clock, and extra args.
    for bad_args in [
        vec!["--pod-watch".into(), SAMPLE_CLOCK.into()],
        pod_watch_args(&["--pod-watch"], POD_WATCH_PATH),
        pod_watch_args(&["--pod-watch", "--availability"], POD_WATCH_PATH),
        pod_watch_args(&["--pod-watch", ""], POD_WATCH_PATH),
        pod_watch_args(&["--pod-watch", "bad clock"], POD_WATCH_PATH),
        pod_watch_args(
            &["--pod-watch", SAMPLE_CLOCK, "--pod-watch", SAMPLE_CLOCK],
            POD_WATCH_PATH,
        ),
        pod_watch_args(
            &[
                "--pod-watch",
                SAMPLE_CLOCK,
                "--availability",
                "--compare",
                "25",
            ],
            POD_WATCH_PATH,
        ),
        pod_watch_args(&["--pod-watch", SAMPLE_CLOCK, "--unknown"], POD_WATCH_PATH),
    ] {
        assert_cli_err(&bad_args, CAPTURE);
    }
    let mut extra = pod_watch_args(
        &["--pod-watch", SAMPLE_CLOCK, "--compare", "25"],
        POD_WATCH_PATH,
    );
    extra.push("extra".into());
    assert_cli_err(&extra, CAPTURE);

    // Oversized stdin and oversized Pod watch file both fail without output.
    assert_cli_err(
        &pod_watch_args(&["--pod-watch", SAMPLE_CLOCK], POD_WATCH_PATH),
        &oversized_svc,
    );
    let dir = tempfile::tempdir().unwrap();
    let huge_path = dir.path().join("huge-pod-watch.json");
    fs::write(&huge_path, &oversized_pods).unwrap();
    assert_cli_err(
        &pod_watch_args(&["--pod-watch", SAMPLE_CLOCK], huge_path.to_str().unwrap()),
        CAPTURE,
    );

    // Free-text secrets in Pod watch or Service watch never leak in output or errors.
    let secret = "do-not-echo-pod-watch";
    let mut secret_pods = pod_watch_capture();
    secret_pods[0]["lists"][0]["items"][0]["metadata"]["annotations"] = json!({"token": secret});
    secret_pods[0]["watch"][0]["events"][0]["object"]["metadata"]["labels"] =
        json!({"secret": secret});
    let secret_pod_path = dir.path().join("secret-pod-watch.json");
    fs::write(&secret_pod_path, serde_json::to_vec(&secret_pods).unwrap()).unwrap();
    let secret_pod_str = secret_pod_path.to_str().unwrap();

    for flags in [
        &["--pod-watch", SAMPLE_CLOCK][..],
        &["--pod-watch", SAMPLE_CLOCK, "--availability"][..],
        &["--pod-watch", SAMPLE_CLOCK, "--compare", "25"][..],
    ] {
        let mut out = Vec::new();
        demo::run(&pod_watch_args(flags, secret_pod_str), CAPTURE, &mut out).unwrap();
        assert!(!std::str::from_utf8(&out).unwrap().contains(secret));
    }

    secret_pods[0]["watch"][0]["events"][0]["type"] = json!(secret);
    let bad_pod_path = dir.path().join("bad-pod-watch.json");
    fs::write(&bad_pod_path, serde_json::to_vec(&secret_pods).unwrap()).unwrap();
    let err = assert_cli_err(
        &pod_watch_args(
            &["--pod-watch", SAMPLE_CLOCK],
            bad_pod_path.to_str().unwrap(),
        ),
        CAPTURE,
    );
    assert!(!err.contains(secret));
}
