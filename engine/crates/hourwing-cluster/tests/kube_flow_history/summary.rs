// SPDX-License-Identifier: Apache-2.0

use super::*;
use summary::{summarize, Query};

fn summary_json(
    grant: Grant<'_>,
    query: Query<'_>,
    services: &ServiceHistory<'_>,
    pods: &PodHistory,
    events: &[Value],
) -> Result<Value, EntityError> {
    let report = summarize(
        grant,
        query,
        services,
        pods,
        &serde_json::to_vec(events).unwrap(),
    )?;
    Ok(serde_json::to_value(report).unwrap())
}

fn default_query(service_uid: &str) -> Query<'_> {
    Query {
        service_uid,
        from_ms: GRANT.from_ms,
        until_ms: GRANT.until_ms,
    }
}

#[test]
fn reused_ip_separates_proven_backends_and_splits_candidate_stale_and_unknown() {
    let (services, pods) = standard();
    let query = default_query("service-1");
    let output =
        serde_json::to_value(summarize(GRANT, query, &services, &pods, OBSERVATIONS).unwrap())
            .unwrap();
    assert_eq!(
        output,
        json!({
            "scope": 2,
            "cluster": "east",
            "namespace": "prod",
            "source": "export-a",
            "service_uid": "service-1",
            "from_ms": 10,
            "until_ms": 40,
            "observations_in_window": 5,
            "proven_observations": 2,
            "other_service_observations": 0,
            "direct_observations": 0,
            "proven_backends": [
                {
                    "pod_uid": "pod-a",
                    "pod": "checkout-pod",
                    "observations": 1,
                    "first_ms": 19,
                    "last_ms": 19
                },
                {
                    "pod_uid": "pod-b",
                    "pod": "checkout-pod",
                    "observations": 1,
                    "first_ms": 30,
                    "last_ms": 30
                }
            ],
            "unattributed": {
                "candidate_only": {
                    "observations": 1,
                    "first_ms": 10,
                    "last_ms": 10,
                    "candidate_pod_uids": ["pod-a"]
                },
                "stale": {
                    "observations": 1,
                    "first_ms": 30,
                    "last_ms": 30,
                    "by_path": {"backend_uid_conflict": 1}
                },
                "unknown": {
                    "observations": 1,
                    "first_ms": 20,
                    "last_ms": 20,
                    "by_path": {"unknown_service": 1}
                }
            }
        })
    );

    let serialized = output.to_string();
    for forbidden in ["node-a", "node-b", "request"] {
        assert!(!serialized.contains(forbidden));
    }

    // Reordering and replaying identical rows must produce the exact same summary.
    let mut replay = rows(OBSERVATIONS);
    replay.reverse();
    replay.push(replay[0].clone());
    assert_eq!(
        summary_json(GRANT, query, &services, &pods, &replay).unwrap(),
        output
    );

    // Additional distinct observation records for the same Pod UID accumulate
    // into its group and widen first_ms..=last_ms.
    let mut earlier = rows(OBSERVATIONS).remove(1);
    earlier["event_id"] = json!("paired-earlier");
    earlier["at_ms"] = json!(12);
    let mut with_earlier = rows(OBSERVATIONS);
    with_earlier.push(earlier);
    let widened = summary_json(GRANT, query, &services, &pods, &with_earlier).unwrap();
    assert_eq!(widened["observations_in_window"], 6);
    assert_eq!(widened["proven_observations"], 3);
    assert_eq!(
        widened["proven_backends"][0],
        json!({
            "pod_uid": "pod-a",
            "pod": "checkout-pod",
            "observations": 2,
            "first_ms": 12,
            "last_ms": 19
        })
    );
}

#[test]
fn vip_only_and_direct_observations_never_credit_a_proven_backend() {
    let (frames, shots) = with_peer();
    let (services, pods) = indexes(OWNER, &frames, &shots);
    let mut direct = rows(OBSERVATIONS).remove(1);
    direct["event_id"] = json!("direct-same-ms");
    direct.as_object_mut().unwrap().remove("service");
    let events = [rows(OBSERVATIONS).remove(0), paired(), direct];
    let out = summary_json(GRANT, default_query("service-1"), &services, &pods, &events).unwrap();
    assert_eq!(out["observations_in_window"], 3);
    assert_eq!(out["proven_observations"], 1);
    assert_eq!(out["other_service_observations"], 0);
    assert_eq!(out["direct_observations"], 1);
    assert_eq!(
        out["proven_backends"],
        json!([
            {
                "pod_uid": "pod-c",
                "pod": "peer",
                "observations": 1,
                "first_ms": 19,
                "last_ms": 19
            }
        ])
    );
    assert_eq!(
        out["unattributed"]["candidate_only"],
        json!({
            "observations": 1,
            "first_ms": 10,
            "last_ms": 10,
            "candidate_pod_uids": ["pod-a", "pod-c"]
        })
    );
    assert_eq!(out["unattributed"]["stale"]["observations"], 0);
    assert_eq!(out["unattributed"]["unknown"]["observations"], 0);

    // Witnessed empty EndpointSlice keeps vip_only in candidate_only (with empty
    // candidate list), distinct from missing slices which land in unknown.
    let mut empty_frames = rows(SERVICES);
    empty_frames[0]["endpoint_slices"][0]["endpoints"] = json!([]);
    let (empty_services, base_pods) = indexes(OWNER, &empty_frames, &rows(PODS));
    let vip = rows(OBSERVATIONS).remove(0);
    let empty_out = summary_json(
        GRANT,
        default_query("service-1"),
        &empty_services,
        &base_pods,
        std::slice::from_ref(&vip),
    )
    .unwrap();
    assert_eq!(empty_out["proven_backends"], json!([]));
    assert_eq!(
        empty_out["unattributed"]["candidate_only"],
        json!({
            "observations": 1,
            "first_ms": 10,
            "last_ms": 10,
            "candidate_pod_uids": []
        })
    );
    assert_eq!(empty_out["unattributed"]["unknown"]["observations"], 0);

    empty_frames[0]["endpoint_slices"] = json!([]);
    let (missing_services, base_pods) = indexes(OWNER, &empty_frames, &rows(PODS));
    let missing_out = summary_json(
        GRANT,
        default_query("service-1"),
        &missing_services,
        &base_pods,
        &[vip],
    )
    .unwrap();
    assert_eq!(
        missing_out["unattributed"]["candidate_only"]["observations"],
        0
    );
    assert_eq!(
        missing_out["unattributed"]["unknown"],
        json!({
            "observations": 1,
            "first_ms": 10,
            "last_ms": 10,
            "by_path": {"unknown_service": 1}
        })
    );
}

#[test]
fn same_prefix_service_and_backend_uids_stay_isolated_without_leaking_other_services() {
    let mut shots = rows(PODS);
    for shot in &mut shots[..2] {
        for (name, uid, rv, ip) in [
            ("checkout-pod-1", "pod-a-1", "p-a-1", "192.0.2.9"),
            ("peer-canary", "pod-a-2", "p-a-2", "192.0.2.10"),
        ] {
            let mut pod = shot["objects"][0].clone();
            pod["metadata"]["name"] = json!(name);
            pod["metadata"]["uid"] = json!(uid);
            pod["metadata"]["resourceVersion"] = json!(rv);
            pod["status"]["podIP"] = json!(ip);
            shot["objects"].as_array_mut().unwrap().push(pod);

            let mut binding = shot["confirmed_bindings"][0].clone();
            binding["metadata"]["name"] = json!(name);
            binding["metadata"]["uid"] = json!(uid);
            shot["confirmed_bindings"]
                .as_array_mut()
                .unwrap()
                .push(binding);
        }
    }

    let mut frames = rows(SERVICES);
    // Add same-prefix backend pod-a-1 to service-1.
    let mut extra_ep = frames[0]["endpoint_slices"][0]["endpoints"][0].clone();
    extra_ep["addresses"] = json!(["192.0.2.9"]);
    extra_ep["targetRef"]["name"] = json!("checkout-pod-1");
    extra_ep["targetRef"]["uid"] = json!("pod-a-1");
    frames[0]["endpoint_slices"][0]["endpoints"]
        .as_array_mut()
        .unwrap()
        .push(extra_ep);

    // Add same-prefix Service UID service-10 on a separate VIP with pod-a-2.
    let mut svc10 = frames[0]["services"][0].clone();
    svc10["metadata"]["name"] = json!("checkout-canary");
    svc10["metadata"]["uid"] = json!("service-10");
    svc10["spec"]["clusterIP"] = json!("10.96.0.43");
    svc10["spec"]["clusterIPs"] = json!(["10.96.0.43", "fd00::43"]);
    frames[0]["services"].as_array_mut().unwrap().push(svc10);

    let mut slice10 = frames[0]["endpoint_slices"][0].clone();
    slice10["metadata"]["name"] = json!("checkout-canary-slice");
    slice10["metadata"]["uid"] = json!("slice-10");
    slice10["metadata"]["labels"]["kubernetes.io/service-name"] = json!("checkout-canary");
    slice10["metadata"]["ownerReferences"][0]["name"] = json!("checkout-canary");
    slice10["metadata"]["ownerReferences"][0]["uid"] = json!("service-10");
    slice10["endpoints"] = json!([
        {
            "addresses": ["192.0.2.10"],
            "conditions": {"ready": true},
            "targetRef": {
                "kind": "Pod",
                "namespace": "prod",
                "name": "peer-canary",
                "uid": "pod-a-2"
            }
        }
    ]);
    frames[0]["endpoint_slices"]
        .as_array_mut()
        .unwrap()
        .push(slice10);

    let (services, pods) = indexes(OWNER, &frames, &shots);
    let grant = Grant {
        callers: &["pod-a", "pod-a-1", "pod-a-2"],
        services: &["service", "service-1", "service-10"],
        slices: &["slice-1", "slice-10"],
        backends: &["pod-a", "pod-a-1", "pod-a-2"],
        ..GRANT
    };

    let svc1_a = rows(OBSERVATIONS).remove(1);
    let mut svc1_a1 = svc1_a.clone();
    svc1_a1["event_id"] = json!("svc1-pod-a-1");
    svc1_a1["at_ms"] = json!(18);
    svc1_a1["backend"] = json!({"pod_uid": "pod-a-1", "instance": "192.0.2.9:8080"});

    let mut svc10_hit = svc1_a.clone();
    svc10_hit["event_id"] = json!("svc10-hit");
    svc10_hit["at_ms"] = json!(15);
    svc10_hit["service"] = json!({"vip": "10.96.0.43:80", "service_uid": "service-10"});
    svc10_hit["backend"] = json!({"pod_uid": "pod-a-2", "instance": "192.0.2.10:8080"});

    let mut svc10_vip = rows(OBSERVATIONS).remove(0);
    svc10_vip["event_id"] = json!("svc10-vip");
    svc10_vip["at_ms"] = json!(16);
    svc10_vip["service"] = json!({"vip": "10.96.0.43:80"});

    let events = [svc1_a, svc1_a1, svc10_hit, svc10_vip];

    let s1 = summary_json(grant, default_query("service-1"), &services, &pods, &events).unwrap();
    assert_eq!(s1["observations_in_window"], 4);
    assert_eq!(s1["proven_observations"], 2);
    assert_eq!(s1["other_service_observations"], 2);
    assert_eq!(
        s1["proven_backends"],
        json!([
            {
                "pod_uid": "pod-a",
                "pod": "checkout-pod",
                "observations": 1,
                "first_ms": 19,
                "last_ms": 19
            },
            {
                "pod_uid": "pod-a-1",
                "pod": "checkout-pod-1",
                "observations": 1,
                "first_ms": 18,
                "last_ms": 18
            }
        ])
    );
    let s1_text = s1.to_string();
    for hidden in [
        "service-10",
        "checkout-canary",
        "slice-10",
        "pod-a-2",
        "peer-canary",
    ] {
        assert!(!s1_text.contains(hidden));
    }

    let s10 = summary_json(
        grant,
        default_query("service-10"),
        &services,
        &pods,
        &events,
    )
    .unwrap();
    assert_eq!(s10["observations_in_window"], 4);
    assert_eq!(s10["proven_observations"], 1);
    assert_eq!(s10["other_service_observations"], 2);
    assert_eq!(
        s10["proven_backends"],
        json!([
            {
                "pod_uid": "pod-a-2",
                "pod": "peer-canary",
                "observations": 1,
                "first_ms": 15,
                "last_ms": 15
            }
        ])
    );
    assert_eq!(
        s10["unattributed"]["candidate_only"],
        json!({
            "observations": 1,
            "first_ms": 16,
            "last_ms": 16,
            "candidate_pod_uids": ["pod-a-2"]
        })
    );
    let s10_text = s10.to_string();
    for hidden in ["\"service-1\"", "\"pod-a\"", "pod-a-1", "checkout-pod"] {
        assert!(!s10_text.contains(hidden));
    }

    let prefix = summary_json(grant, default_query("service"), &services, &pods, &events).unwrap();
    assert_eq!(prefix["observations_in_window"], 4);
    assert_eq!(prefix["proven_observations"], 0);
    assert_eq!(prefix["other_service_observations"], 4);
    assert_eq!(prefix["proven_backends"], json!([]));
    let prefix_text = prefix.to_string();
    for hidden in ["service-1", "service-10", "pod-a", "checkout"] {
        assert!(!prefix_text.contains(hidden));
    }
}

#[test]
fn stale_rebuilt_service_and_unverified_paths_partition_cleanly_without_identity_leak() {
    let mut frames = rows(SERVICES);
    frames[1]["services"][0]["metadata"]["uid"] = json!("service-2");
    let slice = &mut frames[1]["endpoint_slices"][0]["metadata"];
    slice["uid"] = json!("slice-2");
    slice["ownerReferences"][0]["uid"] = json!("service-2");
    let (services, pods) = indexes(OWNER, &frames, &rows(PODS));

    let valid_s1 = rows(OBSERVATIONS).remove(1);
    let mut stale_s1_on_s2 = rows(OBSERVATIONS).remove(3);
    stale_s1_on_s2["event_id"] = json!("stale-svc-uid");
    let events = [valid_s1, stale_s1_on_s2];

    let s1 = summary_json(GRANT, default_query("service-1"), &services, &pods, &events).unwrap();
    assert_eq!(s1["observations_in_window"], 2);
    assert_eq!(s1["proven_observations"], 1);
    assert_eq!(s1["other_service_observations"], 0);
    assert_eq!(
        s1["unattributed"]["stale"],
        json!({
            "observations": 1,
            "first_ms": 30,
            "last_ms": 30,
            "by_path": {"service_uid_conflict": 1}
        })
    );
    for hidden in ["service-2", "pod-b", "slice-2"] {
        assert!(!s1.to_string().contains(hidden));
    }

    let s2 = summary_json(GRANT, default_query("service-2"), &services, &pods, &events).unwrap();
    assert_eq!(s2["observations_in_window"], 2);
    assert_eq!(s2["proven_observations"], 0);
    assert_eq!(s2["other_service_observations"], 1);
    assert_eq!(
        s2["unattributed"]["stale"],
        json!({
            "observations": 1,
            "first_ms": 30,
            "last_ms": 30,
            "by_path": {"service_uid_conflict": 1}
        })
    );
    for hidden in ["service-1", "pod-a", "slice-1"] {
        assert!(!s2.to_string().contains(hidden));
    }

    // Cover BackendOutsideMembership (stale) plus MissingServiceUid,
    // UnverifiedBackend, and UnverifiedCaller (all unknown).
    let (_, shots_with_peer) = with_peer();
    let (base_services, peer_pods) = indexes(OWNER, &rows(SERVICES), &shots_with_peer);
    let mut outside = paired();
    outside["event_id"] = json!("outside-member");
    outside["at_ms"] = json!(11);

    let mut missing_svc_uid = rows(OBSERVATIONS).remove(1);
    missing_svc_uid["event_id"] = json!("missing-svc-uid");
    missing_svc_uid["at_ms"] = json!(12);
    missing_svc_uid["service"]["service_uid"] = Value::Null;

    let mut unverified_backend = rows(OBSERVATIONS).remove(1);
    unverified_backend["event_id"] = json!("unverified-backend");
    unverified_backend["at_ms"] = json!(14);
    unverified_backend["backend"]["pod_uid"] = Value::Null;

    let mut unverified_caller = rows(OBSERVATIONS).remove(1);
    unverified_caller["event_id"] = json!("unverified-caller");
    unverified_caller["at_ms"] = json!(16);
    unverified_caller["caller"] = Value::Null;

    let mixed = summary_json(
        GRANT,
        default_query("service-1"),
        &base_services,
        &peer_pods,
        &[
            outside,
            missing_svc_uid,
            unverified_backend,
            unverified_caller,
        ],
    )
    .unwrap();
    assert_eq!(mixed["observations_in_window"], 4);
    assert_eq!(mixed["proven_observations"], 0);
    assert_eq!(mixed["proven_backends"], json!([]));
    assert_eq!(
        mixed["unattributed"]["stale"],
        json!({
            "observations": 1,
            "first_ms": 11,
            "last_ms": 11,
            "by_path": {"backend_outside_membership": 1}
        })
    );
    assert_eq!(
        mixed["unattributed"]["unknown"],
        json!({
            "observations": 3,
            "first_ms": 12,
            "last_ms": 16,
            "by_path": {
                "missing_service_uid": 1,
                "unverified_backend": 1,
                "unverified_caller": 1
            }
        })
    );
    assert!(!mixed.to_string().contains("pod-c"));
}

#[test]
fn half_open_window_boundaries_and_out_of_window_validation() {
    let (services, pods) = standard();
    let all = rows(OBSERVATIONS);

    // [10, 20): includes 10 (vip-only) and 19 (paired), excludes 20 (gap) and 30.
    let w1 = summary_json(
        GRANT,
        Query {
            service_uid: "service-1",
            from_ms: 10,
            until_ms: 20,
        },
        &services,
        &pods,
        &all,
    )
    .unwrap();
    assert_eq!(w1["observations_in_window"], 2);
    assert_eq!(w1["proven_observations"], 1);
    assert_eq!(w1["proven_backends"][0]["pod_uid"], "pod-a");
    assert_eq!(w1["unattributed"]["candidate_only"]["observations"], 1);
    assert_eq!(w1["unattributed"]["unknown"]["observations"], 0);
    assert_eq!(w1["unattributed"]["stale"]["observations"], 0);

    // [19, 30): includes 19 (paired) and 20 (gap), excludes 10 and 30.
    let w2 = summary_json(
        GRANT,
        Query {
            service_uid: "service-1",
            from_ms: 19,
            until_ms: 30,
        },
        &services,
        &pods,
        &all,
    )
    .unwrap();
    assert_eq!(w2["observations_in_window"], 2);
    assert_eq!(w2["proven_observations"], 1);
    assert_eq!(w2["proven_backends"][0]["pod_uid"], "pod-a");
    assert_eq!(w2["unattributed"]["candidate_only"]["observations"], 0);
    assert_eq!(w2["unattributed"]["unknown"]["observations"], 1);
    assert_eq!(w2["unattributed"]["stale"]["observations"], 0);

    // [30, 31): single millisecond inclusive start, exclusive end.
    let w3 = summary_json(
        GRANT,
        Query {
            service_uid: "service-1",
            from_ms: 30,
            until_ms: 31,
        },
        &services,
        &pods,
        &all,
    )
    .unwrap();
    assert_eq!(w3["observations_in_window"], 2);
    assert_eq!(w3["proven_observations"], 1);
    assert_eq!(w3["proven_backends"][0]["pod_uid"], "pod-b");
    assert_eq!(w3["unattributed"]["stale"]["observations"], 1);

    // Empty sub-window [11, 19) and empty observation batch.
    let empty_events: &[Value] = &[];
    for (query, events) in [
        (
            Query {
                service_uid: "service-1",
                from_ms: 11,
                until_ms: 19,
            },
            all.as_slice(),
        ),
        (default_query("service-1"), empty_events),
    ] {
        let empty = summary_json(GRANT, query, &services, &pods, events).unwrap();
        assert_eq!(empty["observations_in_window"], 0);
        assert_eq!(empty["proven_observations"], 0);
        assert_eq!(empty["other_service_observations"], 0);
        assert_eq!(empty["direct_observations"], 0);
        assert_eq!(empty["proven_backends"], json!([]));
        assert_eq!(
            empty["unattributed"],
            json!({
                "candidate_only": {
                    "observations": 0,
                    "first_ms": null,
                    "last_ms": null,
                    "candidate_pod_uids": []
                },
                "stale": {
                    "observations": 0,
                    "first_ms": null,
                    "last_ms": null,
                    "by_path": {}
                },
                "unknown": {
                    "observations": 0,
                    "first_ms": null,
                    "last_ms": null,
                    "by_path": {}
                }
            })
        );
    }

    // Even an observation outside the summary sub-window [19, 30) must pass
    // full validation and authorization.
    let mut bad_outside = rows(OBSERVATIONS);
    bad_outside[0]["protocol"] = json!("UDP");
    assert_eq!(
        summary_json(
            GRANT,
            Query {
                service_uid: "service-1",
                from_ms: 19,
                until_ms: 30,
            },
            &services,
            &pods,
            &bad_outside,
        ),
        Err(EntityError::InvalidInput)
    );

    // Summary window extending outside the grant fails closed with ScopeMismatch.
    for (from_ms, until_ms) in [(9, 40), (10, 41), (9, 41)] {
        assert_eq!(
            summary_json(
                GRANT,
                Query {
                    service_uid: "service-1",
                    from_ms,
                    until_ms,
                },
                &services,
                &pods,
                &all,
            ),
            Err(EntityError::ScopeMismatch)
        );
    }
}

#[test]
fn reject_unauthorized_target_malformed_inputs_and_bad_cli_syntax() {
    let (services, pods) = standard();

    // Target Service UID not granted in Grant::services fails closed, even on empty input.
    let narrowed_grant = Grant {
        services: &["service-1"],
        ..GRANT
    };
    assert_eq!(
        summary_json(
            narrowed_grant,
            default_query("service-2"),
            &services,
            &pods,
            &[]
        ),
        Err(EntityError::ScopeMismatch)
    );
    assert_eq!(
        summary_json(
            narrowed_grant,
            default_query("service-10"),
            &services,
            &pods,
            &rows(OBSERVATIONS)
        ),
        Err(EntityError::ScopeMismatch)
    );

    // Unauthorized candidate backend fails closed even on vip-only.
    let (peer_frames, peer_shots) = with_peer();
    let (peer_services, peer_pods) = indexes(OWNER, &peer_frames, &peer_shots);
    let partial_backends = Grant {
        backends: &["pod-a"],
        ..GRANT
    };
    assert_eq!(
        summary_json(
            partial_backends,
            default_query("service-1"),
            &peer_services,
            &peer_pods,
            &[rows(OBSERVATIONS).remove(0)],
        ),
        Err(EntityError::ScopeMismatch)
    );

    // Malformed target Service UID or invalid/reversed summary window.
    let too_long = "a".repeat(254);
    for bad_uid in ["", " ", "*", "service/1", "service 1", too_long.as_str()] {
        assert_eq!(
            summary_json(GRANT, default_query(bad_uid), &services, &pods, &[]),
            Err(EntityError::InvalidInput)
        );
    }
    for (from_ms, until_ms) in [(20, 20), (30, 20)] {
        assert_eq!(
            summary_json(
                GRANT,
                Query {
                    service_uid: "service-1",
                    from_ms,
                    until_ms,
                },
                &services,
                &pods,
                &[],
            ),
            Err(EntityError::InvalidInput)
        );
    }

    // Malformed JSON, non-canonical socket, conflicting duplicate event_id, and budgets.
    assert_eq!(
        summarize(GRANT, default_query("service-1"), &services, &pods, b"{"),
        Err(EntityError::InvalidInput)
    );
    let mut bad_socket = rows(OBSERVATIONS).remove(1);
    bad_socket["backend"]["instance"] = json!("192.0.2.8:08080");
    assert_eq!(
        summary_json(
            GRANT,
            default_query("service-1"),
            &services,
            &pods,
            &[bad_socket]
        ),
        Err(EntityError::InvalidInput)
    );
    let mut dup_a = rows(OBSERVATIONS).remove(0);
    let dup_b = rows(OBSERVATIONS).remove(1);
    dup_a["event_id"] = dup_b["event_id"].clone();
    assert_eq!(
        summary_json(
            GRANT,
            default_query("service-1"),
            &services,
            &pods,
            &[dup_a, dup_b]
        ),
        Err(EntityError::AmbiguousHistory)
    );
    assert_eq!(
        summarize(
            GRANT,
            default_query("service-1"),
            &services,
            &pods,
            &vec![b' '; history::MAX_INPUT_BYTES + 1]
        ),
        Err(EntityError::Budget)
    );
    assert_eq!(
        summary_json(
            Grant {
                owner: EntityScope {
                    scope: ScopeId::PLATFORM,
                    ..OWNER
                },
                ..GRANT
            },
            default_query("service-1"),
            &services,
            &pods,
            &[],
        ),
        Err(EntityError::InvalidInput)
    );

    // CLI trailing mode parsing keeps the original command unchanged and rejects malformed flags.
    let parse = |items: &[&str]| {
        let owned: Vec<String> = items.iter().map(|&s| s.to_owned()).collect();
        Query::parse(&owned, 10, 40)
            .map(|opt| opt.map(|q| (q.service_uid.to_owned(), q.from_ms, q.until_ms)))
    };
    assert_eq!(parse(&[]).unwrap(), None);
    assert_eq!(
        parse(&["--summary", "service-1"]).unwrap(),
        Some(("service-1".to_owned(), 10, 40))
    );
    assert_eq!(
        parse(&["--summary", "service-1", "19", "30"]).unwrap(),
        Some(("service-1".to_owned(), 19, 30))
    );
    for bad in [
        ["--summary"].as_slice(),
        ["--summary", "service-1", "19"].as_slice(),
        ["--summary", "service-1", "19", "30", "extra"].as_slice(),
        ["--summary", "service-1", "19.5", "30"].as_slice(),
        ["--other", "service-1"].as_slice(),
    ] {
        assert!(parse(bad).is_err());
    }
}
