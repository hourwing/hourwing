// SPDX-License-Identifier: Apache-2.0
//! Exercise the explicit offline LIST/WATCH flow input mode through the real
//! Pod and Service watch importers and the original flow resolver, summary and
//! comparison paths.

use super::*;
use std::fs;
use std::time::Duration;
use summary::{Mode, Query};
use watch::{pod_watch, render, run, Export, Limits, Source, WatchHistory};

const SERVICE_WATCH: &[u8] = include_bytes!("../../examples/kube_service_watch/capture.json");
const POD_WATCH: &[u8] = include_bytes!("../../examples/kube_entity_watch/capture.json");
const SERVICE_WATCH_PATH: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/examples/kube_service_watch/capture.json"
);
const POD_WATCH_PATH: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/examples/kube_entity_watch/capture.json"
);
const TRUSTED: Source<'static> = Source {
    owner: OWNER,
    issuer: "local",
};
const CLOCK: &str = "tablet-clock";
const WATCH_GRANT: Grant<'static> = Grant {
    owner: OWNER,
    source: "export-a",
    from_ms: 8,
    until_ms: 42,
    callers: &["pod-a", "pod-b", "pod-c"],
    services: &["svc-a", "svc-b"],
    slices: &["slice-a", "slice-b"],
    backends: &["pod-a", "pod-b", "pod-c"],
};

fn export(bytes: &[u8]) -> Export<'static, '_> {
    Export {
        source: TRUSTED,
        sample_clock: CLOCK,
        bytes,
    }
}

fn paired_event(id: &str, at_ms: i64, service: &str, caller: &str, backend: &str) -> Value {
    json!({
        "scope": 2,
        "cluster": "east",
        "namespace": "prod",
        "source": WATCH_GRANT.source,
        "event_id": id,
        "at_ms": at_ms,
        "protocol": "TCP",
        "caller": {"pod_uid": caller, "instance": "192.0.2.8:8080"},
        "service": {"vip": "10.96.0.42:80", "service_uid": service},
        "backend": {"pod_uid": backend, "instance": "192.0.2.8:8080"}
    })
}

fn vip_only_event(id: &str, at_ms: i64, caller: &str) -> Value {
    json!({
        "scope": 2,
        "cluster": "east",
        "namespace": "prod",
        "source": WATCH_GRANT.source,
        "event_id": id,
        "at_ms": at_ms,
        "protocol": "TCP",
        "caller": {"pod_uid": caller, "instance": "192.0.2.8:8080"},
        "service": {"vip": "10.96.0.42:80"}
    })
}

fn direct_event(id: &str, at_ms: i64, pod: &str) -> Value {
    json!({
        "scope": 2,
        "cluster": "east",
        "namespace": "prod",
        "source": WATCH_GRANT.source,
        "event_id": id,
        "at_ms": at_ms,
        "protocol": "TCP",
        "caller": {"pod_uid": pod, "instance": "192.0.2.8:8080"},
        "backend": {"pod_uid": pod, "instance": "192.0.2.8:8080"}
    })
}

fn watch_observations() -> Vec<Value> {
    vec![
        // Pod watch loses [10, 16) on pod-a's label-only revision.
        paired_event("label-gap", 12, "svc-a", "pod-a", "pod-a"),
        // Certified [16, 20) for svc-a -> pod-a: VIP-only stays candidate-only.
        vip_only_event("vip-only-a", 16, "pod-a"),
        paired_event("proven-a", 18, "svc-a", "pod-a", "pod-a"),
        // Disconnect and Pod replacement gap [20, 30).
        paired_event("disconnect-gap", 24, "svc-a", "pod-a", "pod-a"),
        // Reused VIP and Pod IP after relist: [30, 33) certifies svc-b -> pod-b (even unready).
        paired_event("proven-b", 30, "svc-b", "pod-b", "pod-b"),
        paired_event("stale-pod-uid", 31, "svc-b", "pod-b", "pod-a"),
        // Service slice mutation gap [33, 37) while Pod watch still certifies pod-b on [30, 40).
        paired_event("slice-change-gap", 35, "svc-b", "pod-b", "pod-b"),
        // Witnessed empty EndpointSlice [37, 40) while pod-b remains certified.
        paired_event("empty-slice-outside", 38, "svc-b", "pod-b", "pod-b"),
        direct_event("direct-b", 38, "pod-b"),
    ]
}

fn first_segment(bytes: &[u8]) -> Value {
    serde_json::from_slice::<Vec<Value>>(bytes)
        .unwrap()
        .remove(0)
}

fn pod_cut(end: i64) -> Value {
    json!({"continuous": true, "through_ms": end, "observed_ms": end + 1, "events": []})
}

fn service_cut(end: i64) -> Value {
    json!({"services": pod_cut(end), "endpoint_slices": pod_cut(end)})
}

fn cli_args(
    issuer: &str,
    sample_clock: &str,
    service_uids: &str,
    backends: &str,
    events_path: &str,
    tail: &[&str],
) -> Vec<String> {
    let mut args = [
        "--watch",
        issuer,
        sample_clock,
        "2",
        "east",
        "prod",
        WATCH_GRANT.source,
        "8",
        "42",
        "pod-a,pod-b",
        service_uids,
        "slice-a,slice-b",
        backends,
        POD_WATCH_PATH,
        SERVICE_WATCH_PATH,
        events_path,
    ]
    .into_iter()
    .map(String::from)
    .collect::<Vec<_>>();
    args.extend(tail.iter().map(|s| (*s).to_owned()));
    args
}

#[test]
fn watch_captures_attribute_reused_ip_and_expose_gaps_across_lookup_summary_and_compare() {
    let history =
        WatchHistory::import(export(SERVICE_WATCH), export(POD_WATCH), Limits::MAX).unwrap();
    let events = watch_observations();
    let bytes = serde_json::to_vec(&events).unwrap();

    let findings = history.resolve(WATCH_GRANT, export(&bytes)).unwrap();
    let output = serde_json::to_value(&findings).unwrap();
    let rendered = render(
        WATCH_GRANT,
        &Mode::Lookup,
        export(SERVICE_WATCH),
        export(POD_WATCH),
        export(&bytes),
        Limits::MAX,
    )
    .unwrap();
    assert_eq!(serde_json::from_slice::<Value>(&rendered).unwrap(), output);

    // Reordering and replaying identical rows must deduplicate to the exact same result.
    let mut replayed = events.clone();
    replayed.reverse();
    replayed.push(events[1].clone());
    replayed.push(events[2].clone());
    let replayed_bytes = serde_json::to_vec(&replayed).unwrap();
    assert_eq!(
        serde_json::to_value(
            history
                .resolve(WATCH_GRANT, export(&replayed_bytes))
                .unwrap()
        )
        .unwrap(),
        output
    );

    let rows = output.as_array().unwrap();
    assert_eq!(rows.len(), 9);
    assert_eq!(rows[0]["observation"]["event_id"], "label-gap");
    assert_eq!(rows[0]["path"], "unknown_service");
    assert_eq!(rows[0]["api_membership"], json!({"status": "unknown"}));
    assert_eq!(rows[0]["observed_backend"]["status"], "unknown_placement");

    assert_eq!(rows[1]["observation"]["event_id"], "vip-only-a");
    assert_eq!(rows[1]["path"], "vip_only");
    assert_eq!(
        rows[1]["observed_backend"],
        json!({"status": "not_observed"})
    );
    assert_eq!(rows[1]["api_membership"]["service_uid"], "svc-a");
    assert_eq!(rows[1]["api_membership"]["backends"][0]["pod_uid"], "pod-a");

    assert_eq!(rows[2]["observation"]["event_id"], "proven-a");
    assert_eq!(rows[2]["path"], "observed_via_service");
    assert_eq!(rows[2]["observed_backend"]["pod_uid"], "pod-a");

    assert_eq!(rows[3]["observation"]["event_id"], "disconnect-gap");
    assert_eq!(rows[3]["path"], "unknown_service");
    assert_eq!(rows[3]["observed_backend"]["status"], "unknown_placement");

    assert_eq!(rows[4]["observation"]["event_id"], "proven-b");
    assert_eq!(rows[4]["path"], "observed_via_service");
    assert_eq!(rows[4]["api_membership"]["service_uid"], "svc-b");
    assert_eq!(rows[4]["observed_backend"]["pod_uid"], "pod-b");

    assert_eq!(rows[5]["observation"]["event_id"], "stale-pod-uid");
    assert_eq!(rows[5]["path"], "backend_uid_conflict");
    assert_eq!(rows[5]["observed_backend"]["status"], "unknown_placement");

    // Direct backend verification survives the Service EndpointSlice mutation gap.
    assert_eq!(rows[6]["observation"]["event_id"], "slice-change-gap");
    assert_eq!(rows[6]["path"], "unknown_service");
    assert_eq!(rows[6]["api_membership"], json!({"status": "unknown"}));
    assert_eq!(rows[6]["observed_backend"]["status"], "verified");
    assert_eq!(rows[6]["observed_backend"]["pod_uid"], "pod-b");

    // At 38, rows sort stably by at_ms after event_id sort ("direct-b" < "empty-slice-outside").
    assert_eq!(rows[7]["observation"]["event_id"], "direct-b");
    assert_eq!(rows[7]["path"], "observed_direct");
    assert!(rows[7]["api_membership"].is_null());
    assert_eq!(rows[7]["observed_backend"]["pod_uid"], "pod-b");

    assert_eq!(rows[8]["observation"]["event_id"], "empty-slice-outside");
    assert_eq!(rows[8]["path"], "backend_outside_membership");
    assert_eq!(rows[8]["api_membership"]["status"], "known");
    assert_eq!(rows[8]["api_membership"]["backends"], json!([]));
    assert_eq!(rows[8]["observed_backend"]["pod_uid"], "pod-b");
    assert!(!output.to_string().contains("node-a"));

    let query_a = Query {
        service_uid: "svc-a",
        from_ms: 8,
        until_ms: 42,
    };
    let summary_a = serde_json::to_value(
        history
            .summarize(WATCH_GRANT, query_a, export(&bytes))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        summary_a,
        json!({
            "scope": 2,
            "cluster": "east",
            "namespace": "prod",
            "source": "export-a",
            "service_uid": "svc-a",
            "from_ms": 8,
            "until_ms": 42,
            "observations_in_window": 9,
            "proven_observations": 1,
            "other_service_observations": 3,
            "direct_observations": 1,
            "proven_backends": [
                {
                    "pod_uid": "pod-a",
                    "pod": "checkout-pod",
                    "observations": 1,
                    "first_ms": 18,
                    "last_ms": 18
                }
            ],
            "unattributed": {
                "candidate_only": {
                    "observations": 1,
                    "first_ms": 16,
                    "last_ms": 16,
                    "candidate_pod_uids": ["pod-a"]
                },
                "stale": {
                    "observations": 0,
                    "first_ms": null,
                    "last_ms": null,
                    "by_path": {}
                },
                "unknown": {
                    "observations": 3,
                    "first_ms": 12,
                    "last_ms": 35,
                    "by_path": {"unknown_service": 3}
                }
            }
        })
    );
    for hidden in ["svc-b", "slice-b", "pod-b", "node-a"] {
        assert!(!summary_a.to_string().contains(hidden));
    }

    let query_b = Query {
        service_uid: "svc-b",
        from_ms: 8,
        until_ms: 42,
    };
    let summary_b = serde_json::to_value(
        history
            .summarize(WATCH_GRANT, query_b, export(&bytes))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(summary_b["proven_observations"], 1);
    assert_eq!(summary_b["other_service_observations"], 2);
    assert_eq!(summary_b["direct_observations"], 1);
    assert_eq!(
        summary_b["unattributed"]["candidate_only"]["observations"],
        0
    );
    assert_eq!(
        summary_b["unattributed"]["stale"],
        json!({
            "observations": 2,
            "first_ms": 31,
            "last_ms": 38,
            "by_path": {
                "backend_outside_membership": 1,
                "backend_uid_conflict": 1
            }
        })
    );
    assert_eq!(summary_b["unattributed"]["unknown"]["observations"], 3);
    for hidden in ["svc-a", "slice-a", "pod-a", "node-a"] {
        assert!(!summary_b.to_string().contains(hidden));
    }

    let compared = serde_json::to_value(
        history
            .compare(WATCH_GRANT, query_b, 32, export(&bytes))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        compared,
        json!({
            "scope": 2,
            "cluster": "east",
            "namespace": "prod",
            "source": "export-a",
            "service_uid": "svc-b",
            "split_ms": 32,
            "before": {
                "from_ms": 8,
                "until_ms": 32,
                "observations_in_window": 6,
                "proven_observations": 1,
                "candidate_only_observations": 0,
                "stale_observations": 1,
                "unknown_observations": 2,
                "other_service_observations": 2,
                "direct_observations": 0
            },
            "after": {
                "from_ms": 32,
                "until_ms": 42,
                "observations_in_window": 3,
                "proven_observations": 0,
                "candidate_only_observations": 0,
                "stale_observations": 1,
                "unknown_observations": 1,
                "other_service_observations": 0,
                "direct_observations": 1
            },
            "proven_backends": [
                {
                    "pod_uid": "pod-b",
                    "before_observations": 1,
                    "after_observations": 0,
                    "delta_observations": -1
                }
            ]
        })
    );
    assert_eq!(
        serde_json::to_value(
            history
                .compare(WATCH_GRANT, query_b, 32, export(&replayed_bytes))
                .unwrap()
        )
        .unwrap(),
        compared
    );
}

#[test]
fn staggered_disconnects_relists_and_same_ms_halves_stay_strictly_separate() {
    let mut pods = [first_segment(POD_WATCH), first_segment(POD_WATCH)];
    let mut lost_pod = pod_cut(26);
    lost_pod["continuous"] = json!(false);
    pods[0]["watch"] = json!([pod_cut(24), lost_pod, pod_cut(28)]);
    pods[1]["requested_ms"] = json!(30);
    pods[1]["observed_ms"] = json!(31);
    pods[1]["watch"] = json!([pod_cut(40)]);

    let mut services = [first_segment(SERVICE_WATCH), first_segment(SERVICE_WATCH)];
    let mut lost_slice = service_cut(16);
    lost_slice["endpoint_slices"]["continuous"] = json!(false);
    services[0]["watch"] = json!([service_cut(14), lost_slice, service_cut(18)]);
    services[1]["requested_ms"] = json!(20);
    services[1]["observed_ms"] = json!(21);
    services[1]["watch"] = json!([service_cut(38)]);

    let service_bytes = serde_json::to_vec(&services).unwrap();
    let pod_bytes = serde_json::to_vec(&pods).unwrap();
    let history =
        WatchHistory::import(export(&service_bytes), export(&pod_bytes), Limits::MAX).unwrap();

    let events = vec![
        paired_event("before-disconnect", 12, "svc-a", "pod-a", "pod-a"),
        paired_event("service-gap", 17, "svc-a", "pod-a", "pod-a"),
        paired_event("after-service-relist", 22, "svc-a", "pod-a", "pod-a"),
        paired_event("pod-gap", 27, "svc-a", "pod-a", "pod-a"),
        paired_event("after-both-relist", 34, "svc-a", "pod-a", "pod-a"),
    ];
    let event_bytes = serde_json::to_vec(&events).unwrap();
    let out =
        serde_json::to_value(history.resolve(WATCH_GRANT, export(&event_bytes)).unwrap()).unwrap();
    assert_eq!(out[0]["path"], "observed_via_service");
    assert_eq!(out[1]["path"], "unknown_service");
    assert_eq!(out[1]["observed_backend"]["status"], "verified");
    assert_eq!(out[2]["path"], "observed_via_service");
    assert_eq!(out[3]["path"], "unknown_service");
    assert_eq!(out[3]["observed_backend"]["status"], "unknown_placement");
    assert_eq!(out[4]["path"], "observed_via_service");

    // Relisting without a fresh confirmed Binding must leave the post-relist interval unknown.
    let mut missing_binding = pods;
    missing_binding[1]["confirmed_bindings"] = json!([]);
    let missing_pod_bytes = serde_json::to_vec(&missing_binding).unwrap();
    let without_binding = WatchHistory::import(
        export(&service_bytes),
        export(&missing_pod_bytes),
        Limits::MAX,
    )
    .unwrap();
    let degraded = serde_json::to_value(
        without_binding
            .resolve(WATCH_GRANT, export(&event_bytes))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(degraded[2]["path"], "observed_via_service");
    assert_eq!(degraded[4]["path"], "unknown_service");
    assert_eq!(
        degraded[4]["observed_backend"]["status"],
        "unknown_placement"
    );

    // Two independent records at the exact same millisecond (one VIP-only, one direct)
    // must never stitch into ObservedViaService.
    let bundled =
        WatchHistory::import(export(SERVICE_WATCH), export(POD_WATCH), Limits::MAX).unwrap();
    let halves = vec![
        vip_only_event("vip-18", 18, "pod-a"),
        direct_event("direct-18", 18, "pod-a"),
    ];
    let halves_bytes = serde_json::to_vec(&halves).unwrap();
    let resolved =
        serde_json::to_value(bundled.resolve(WATCH_GRANT, export(&halves_bytes)).unwrap()).unwrap();
    assert_eq!(resolved.as_array().unwrap().len(), 2);
    assert_eq!(resolved[0]["observation"]["event_id"], "direct-18");
    assert_eq!(resolved[0]["path"], "observed_direct");
    assert!(resolved[0]["api_membership"].is_null());
    assert_eq!(resolved[1]["observation"]["event_id"], "vip-18");
    assert_eq!(resolved[1]["path"], "vip_only");
    assert_eq!(
        resolved[1]["observed_backend"],
        json!({"status": "not_observed"})
    );

    let query_a = Query {
        service_uid: "svc-a",
        from_ms: 8,
        until_ms: 42,
    };
    let summarized = bundled
        .summarize(WATCH_GRANT, query_a, export(&halves_bytes))
        .unwrap();
    assert_eq!(summarized.proven_observations, 0);
    assert_eq!(summarized.direct_observations, 1);
    assert_eq!(summarized.unattributed.candidate_only.observations, 1);
    assert!(summarized.proven_backends.is_empty());

    // Reusing one event_id across two complementary halves is contradictory.
    let mut conflicting = halves;
    conflicting[1]["event_id"] = conflicting[0]["event_id"].clone();
    let conflicting_bytes = serde_json::to_vec(&conflicting).unwrap();
    assert_eq!(
        bundled
            .resolve(WATCH_GRANT, export(&conflicting_bytes))
            .err(),
        Some(EntityError::AmbiguousHistory)
    );
}

#[test]
fn host_provenance_separate_grants_and_late_revocation_fail_closed() {
    let services = export(SERVICE_WATCH);
    let pods = export(POD_WATCH);
    let events = serde_json::to_vec(&[
        paired_event("first-a", 18, "svc-a", "pod-a", "pod-a"),
        paired_event("second-b", 30, "svc-b", "pod-b", "pod-b"),
    ])
    .unwrap();
    let obs = export(&events);

    // Host issuer, scope and sample_clock must match across all captures.
    let mut other_pod = pods;
    other_pod.source.issuer = "other";
    assert_eq!(
        WatchHistory::import(services, other_pod, Limits::MAX).err(),
        Some(EntityError::ScopeMismatch)
    );
    other_pod = pods;
    other_pod.sample_clock = "collector-local";
    assert_eq!(
        WatchHistory::import(services, other_pod, Limits::MAX).err(),
        Some(EntityError::ScopeMismatch)
    );
    other_pod = pods;
    other_pod.source.owner.cluster = Some("west");
    assert_eq!(
        WatchHistory::import(services, other_pod, Limits::MAX).err(),
        Some(EntityError::ScopeMismatch)
    );

    let mut other_obs = obs;
    other_obs.source.issuer = "other";
    assert_eq!(
        render(
            WATCH_GRANT,
            &Mode::Lookup,
            services,
            pods,
            other_obs,
            Limits::MAX
        ),
        Err(EntityError::ScopeMismatch)
    );
    other_obs = obs;
    other_obs.sample_clock = "collector-local";
    assert_eq!(
        render(
            WATCH_GRANT,
            &Mode::Lookup,
            services,
            pods,
            other_obs,
            Limits::MAX
        ),
        Err(EntityError::ScopeMismatch)
    );

    // Blank or invalid sample_clock / reserved scope fail even when all hosts agree.
    let mut blank_s = services;
    let mut blank_p = pods;
    blank_s.sample_clock = " ";
    blank_p.sample_clock = " ";
    assert_eq!(
        WatchHistory::import(blank_s, blank_p, Limits::MAX).err(),
        Some(EntityError::InvalidInput)
    );

    let mut reserved_svc = first_segment(SERVICE_WATCH);
    let mut reserved_pod = first_segment(POD_WATCH);
    reserved_svc["scope"] = json!(1);
    reserved_pod["scope"] = json!(1);
    let rs_bytes = serde_json::to_vec(&[reserved_svc]).unwrap();
    let rp_bytes = serde_json::to_vec(&[reserved_pod]).unwrap();
    let reserved_source = Source {
        owner: EntityScope {
            scope: ScopeId::PLATFORM,
            ..OWNER
        },
        issuer: "local",
    };
    assert_eq!(
        WatchHistory::import(
            Export {
                source: reserved_source,
                sample_clock: CLOCK,
                bytes: &rs_bytes,
            },
            Export {
                source: reserved_source,
                sample_clock: CLOCK,
                bytes: &rp_bytes,
            },
            Limits::MAX,
        )
        .err(),
        Some(EntityError::InvalidInput)
    );

    // JSON cannot self-authenticate: mismatched issuer in segment 1 or foreign
    // namespace in Pod binding tail rejects the whole import.
    let mut foreign_svc: Vec<Value> = serde_json::from_slice(SERVICE_WATCH).unwrap();
    foreign_svc[1]["endpoint_slices"]["issuer"] = json!("other");
    let foreign_svc_bytes = serde_json::to_vec(&foreign_svc).unwrap();
    assert_eq!(
        WatchHistory::import(export(&foreign_svc_bytes), pods, Limits::MAX).err(),
        Some(EntityError::ScopeMismatch)
    );

    let mut foreign_pod = first_segment(POD_WATCH);
    foreign_pod["watch"][2]["confirmed_bindings"][0]["metadata"]["namespace"] = json!("dev");
    let foreign_pod_bytes = serde_json::to_vec(&[foreign_pod]).unwrap();
    assert_eq!(
        WatchHistory::import(services, export(&foreign_pod_bytes), Limits::MAX).err(),
        Some(EntityError::ScopeMismatch)
    );

    // Revoking ANY single role on the second item fails the entire invocation across all modes.
    let query_a = Query {
        service_uid: "svc-a",
        from_ms: 8,
        until_ms: 42,
    };
    let modes = [
        Mode::Lookup,
        Mode::Summary(query_a),
        Mode::Compare {
            query: query_a,
            split_ms: 25,
        },
    ];
    for revoked in [
        Grant {
            callers: &["pod-a"],
            ..WATCH_GRANT
        },
        Grant {
            services: &["svc-a"],
            ..WATCH_GRANT
        },
        Grant {
            slices: &["slice-a"],
            ..WATCH_GRANT
        },
        // Caller grant for pod-b does not authorize pod-b as a backend.
        Grant {
            backends: &["pod-a"],
            ..WATCH_GRANT
        },
        Grant {
            owner: EntityScope {
                namespace: "dev",
                ..OWNER
            },
            ..WATCH_GRANT
        },
    ] {
        for mode in &modes {
            assert_eq!(
                render(revoked, mode, services, pods, obs, Limits::MAX),
                Err(EntityError::ScopeMismatch)
            );
        }
    }

    // A foreign source on the second observation rejects the entire batch.
    let mut mismatched = vec![
        paired_event("first-a", 18, "svc-a", "pod-a", "pod-a"),
        paired_event("second-b", 30, "svc-b", "pod-b", "pod-b"),
    ];
    mismatched[1]["source"] = json!("foreign-exporter");
    let mismatched_bytes = serde_json::to_vec(&mismatched).unwrap();
    for mode in &modes {
        assert_eq!(
            render(
                WATCH_GRANT,
                mode,
                services,
                pods,
                export(&mismatched_bytes),
                Limits::MAX
            ),
            Err(EntityError::ScopeMismatch)
        );
    }
}

#[test]
fn watch_cli_end_to_end_uses_real_captures_and_emits_zero_bytes_on_failure() {
    let dir = tempfile::tempdir().unwrap();
    let obs_path = dir.path().join("observations.json");
    let mut events = vec![
        vip_only_event("vip-only-a", 16, "pod-a"),
        paired_event("proven-a", 18, "svc-a", "pod-a", "pod-a"),
        paired_event("disconnect-gap", 24, "svc-a", "pod-a", "pod-a"),
        paired_event("proven-b", 30, "svc-b", "pod-b", "pod-b"),
    ];
    // Duplicate one record to verify CLI deduplication end-to-end.
    events.push(events[1].clone());
    fs::write(&obs_path, serde_json::to_vec(&events).unwrap()).unwrap();
    let obs_str = obs_path.to_str().unwrap();

    // 1. Lookup
    let mut out = Vec::new();
    run(
        &cli_args("local", CLOCK, "svc-a,svc-b", "pod-a,pod-b", obs_str, &[]),
        &mut out,
    )
    .unwrap();
    let lookup: Value = serde_json::from_slice(&out).unwrap();
    let rows = lookup.as_array().unwrap();
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[0]["path"], "vip_only");
    assert_eq!(rows[1]["path"], "observed_via_service");
    assert_eq!(rows[1]["observed_backend"]["pod_uid"], "pod-a");
    assert_eq!(rows[2]["path"], "unknown_service");
    assert_eq!(rows[3]["path"], "observed_via_service");
    assert_eq!(rows[3]["observed_backend"]["pod_uid"], "pod-b");

    // 2. Summary
    out.clear();
    run(
        &cli_args(
            "local",
            CLOCK,
            "svc-a,svc-b",
            "pod-a,pod-b",
            obs_str,
            &["--summary", "svc-a"],
        ),
        &mut out,
    )
    .unwrap();
    let summary: Value = serde_json::from_slice(&out).unwrap();
    assert_eq!(summary["observations_in_window"], 4);
    assert_eq!(summary["proven_observations"], 1);
    assert_eq!(summary["other_service_observations"], 1);
    assert_eq!(summary["unattributed"]["candidate_only"]["observations"], 1);
    assert_eq!(summary["unattributed"]["unknown"]["observations"], 1);

    // 3. Compare
    out.clear();
    run(
        &cli_args(
            "local",
            CLOCK,
            "svc-a,svc-b",
            "pod-a,pod-b",
            obs_str,
            &["--compare", "svc-b", "25"],
        ),
        &mut out,
    )
    .unwrap();
    let comparison: Value = serde_json::from_slice(&out).unwrap();
    assert_eq!(comparison["before"]["proven_observations"], 0);
    assert_eq!(comparison["after"]["proven_observations"], 1);
    assert_eq!(
        comparison["proven_backends"],
        json!([
            {
                "pod_uid": "pod-b",
                "before_observations": 0,
                "after_observations": 1,
                "delta_observations": 1
            }
        ])
    );

    // 4. Late-item revocation, role separation failure, and issuer mismatch emit ZERO bytes.
    for bad_args in [
        // Second item's Service UID revoked.
        cli_args("local", CLOCK, "svc-a", "pod-a,pod-b", obs_str, &[]),
        // Second item's backend UID revoked while caller grant still includes pod-b.
        cli_args("local", CLOCK, "svc-a,svc-b", "pod-a", obs_str, &[]),
        // Host issuer disagrees with Service watch capture ("local").
        cli_args("wrong", CLOCK, "svc-a,svc-b", "pod-a,pod-b", obs_str, &[]),
        // Invalid trailing mode flag.
        cli_args(
            "local",
            CLOCK,
            "svc-a,svc-b",
            "pod-a,pod-b",
            obs_str,
            &["--compare", "svc-b"],
        ),
        // Missing --watch flag or truncated args.
        vec!["--watch".into(), "local".into()],
    ] {
        let mut failed_out = Vec::new();
        assert!(run(&bad_args, &mut failed_out).is_err());
        assert!(failed_out.is_empty());
    }

    // 5. Foreign observation source on the late item emits ZERO bytes.
    let bad_obs_path = dir.path().join("foreign_source.json");
    let mut bad_events = events;
    bad_events[3]["source"] = json!("foreign-exporter");
    fs::write(&bad_obs_path, serde_json::to_vec(&bad_events).unwrap()).unwrap();
    let mut failed_out = Vec::new();
    assert!(run(
        &cli_args(
            "local",
            CLOCK,
            "svc-a,svc-b",
            "pod-a,pod-b",
            bad_obs_path.to_str().unwrap(),
            &[],
        ),
        &mut failed_out,
    )
    .is_err());
    assert!(failed_out.is_empty());
}

#[test]
fn watch_input_history_output_and_timeout_limits_fail_closed() {
    let services = export(SERVICE_WATCH);
    let pods = export(POD_WATCH);
    let events = serde_json::to_vec(&[
        paired_event("proven-a", 18, "svc-a", "pod-a", "pod-a"),
        paired_event("disconnect-gap", 24, "svc-a", "pod-a", "pod-a"),
    ])
    .unwrap();
    let obs = export(&events);

    let exact_input = SERVICE_WATCH.len() + POD_WATCH.len() + events.len();
    let baseline = render(
        WATCH_GRANT,
        &Mode::Lookup,
        services,
        pods,
        obs,
        Limits {
            max_input_bytes: exact_input,
            ..Limits::MAX
        },
    )
    .unwrap();
    assert!(baseline.ends_with(b"\n"));

    let exact_output = Limits {
        max_input_bytes: exact_input,
        max_output_bytes: baseline.len(),
        ..Limits::MAX
    };
    assert_eq!(
        render(
            WATCH_GRANT,
            &Mode::Lookup,
            services,
            pods,
            obs,
            exact_output
        )
        .unwrap(),
        baseline
    );

    for over_budget in [
        Limits {
            max_input_bytes: exact_input - 1,
            ..Limits::MAX
        },
        Limits {
            max_history_bytes: 5 * 256,
            ..Limits::MAX
        },
        Limits {
            max_output_bytes: baseline.len() - 1,
            ..Limits::MAX
        },
        Limits {
            timeout: Duration::ZERO,
            ..Limits::MAX
        },
    ] {
        assert_eq!(
            render(WATCH_GRANT, &Mode::Lookup, services, pods, obs, over_budget),
            Err(EntityError::Budget)
        );
    }

    let oversized_events = vec![b' '; history::MAX_INPUT_BYTES + 1];
    assert_eq!(
        render(
            WATCH_GRANT,
            &Mode::Lookup,
            services,
            pods,
            export(&oversized_events),
            Limits::MAX
        ),
        Err(EntityError::Budget)
    );
    let oversized_services = vec![b' '; history::service_watch::MAX_INPUT_BYTES + 1];
    assert_eq!(
        WatchHistory::import(export(&oversized_services), pods, Limits::MAX).err(),
        Some(EntityError::Budget)
    );
    let oversized_pods = vec![b' '; pod_watch::MAX_INPUT_BYTES + 1];
    assert_eq!(
        WatchHistory::import(services, export(&oversized_pods), Limits::MAX).err(),
        Some(EntityError::Budget)
    );
}
