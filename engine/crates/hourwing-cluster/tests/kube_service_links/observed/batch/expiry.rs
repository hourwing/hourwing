// SPDX-License-Identifier: Apache-2.0

use super::super::super::demo::links::watch::{Export, Limits, Source};
use super::*;

const SERVICE_WATCH: &[u8] = include_bytes!("../../../../examples/kube_service_watch/capture.json");
const POD_WATCH: &[u8] = include_bytes!("../../../../examples/kube_entity_watch/capture.json");

const WATCH_FLOW: FlowGrant<'static> = FlowGrant {
    owner: OWNER,
    source: "export-a",
    from_ms: 8,
    until_ms: 1200,
    callers: &["pod-a", "pod-b", "pod-c"],
    services: &["svc-a", "svc-b"],
    slices: &["slice-a", "slice-b"],
    backends: &["pod-a", "pod-b", "pod-c"],
};

fn export(bytes: &[u8]) -> Export<'static, '_> {
    Export {
        source: Source {
            owner: OWNER,
            issuer: "local",
        },
        sample_clock: "tablet-clock",
        bytes,
    }
}

fn first(bytes: &[u8]) -> Value {
    serde_json::from_slice::<Vec<Value>>(bytes)
        .unwrap()
        .remove(0)
}

fn cut(end: i64) -> Value {
    json!({"continuous":true, "through_ms":end, "observed_ms":end + 1, "events":[]})
}

fn pair(end: i64) -> Value {
    json!({"services":cut(end), "endpoint_slices":cut(end)})
}

fn replay(services: &[Value], pods: &[Value]) -> Capture<'static> {
    Capture::import_watch(
        export(&serde_json::to_vec(services).unwrap()),
        export(&serde_json::to_vec(pods).unwrap()),
        Limits::MAX,
    )
    .unwrap()
}

fn peer_endpoint() -> Value {
    json!({"pod_uid":"pod-c", "instance":"192.0.2.9:8080"})
}

fn two_candidates() -> (Value, Value) {
    let mut services = first(SERVICE_WATCH);
    services["watch"] = json!([pair(20)]);
    let endpoints = &mut services["endpoint_slices"]["list"]["items"][0]["endpoints"];
    endpoints.as_array_mut().unwrap().push(json!({
        "addresses":["192.0.2.9"],
        "targetRef":{"kind":"Pod","namespace":"prod","name":"peer","uid":"pod-c"}
    }));
    let mut pods = first(POD_WATCH);
    pods["watch"] = json!([cut(20)]);
    let mut peer_pod = pods["lists"][0]["items"][0].clone();
    let mut binding = pods["confirmed_bindings"][0].clone();
    for object in [&mut peer_pod, &mut binding] {
        object["metadata"]["name"] = json!("peer");
        object["metadata"]["uid"] = json!("pod-c");
    }
    peer_pod["status"]["podIP"] = json!("192.0.2.9");
    pods["lists"][0]["items"]
        .as_array_mut()
        .unwrap()
        .push(peer_pod);
    pods["confirmed_bindings"]
        .as_array_mut()
        .unwrap()
        .push(binding);
    (services, pods)
}

// A calls C; A is outside the EndpointSlice so caller and membership
// continuity can fail independently.
fn separate_caller() -> (Value, Value) {
    let (mut services, pods) = two_candidates();
    services["endpoint_slices"]["list"]["items"][0]["endpoints"]
        .as_array_mut()
        .unwrap()
        .remove(0);
    (services, pods)
}

fn watch_grant() -> Grant<'static> {
    Grant {
        window: range(8, 1200),
        generations: BTreeMap::from([
            ("svc-a", BTreeSet::from(["pod-a", "pod-b", "pod-c"])),
            ("svc-b", BTreeSet::from(["pod-a", "pod-b", "pod-c"])),
        ]),
        ..grant().unwrap()
    }
}

fn watch_event(
    event_id: &str,
    at_ms: i64,
    service_uid: &str,
    caller: Value,
    backend: Value,
) -> Value {
    json!({
        "scope":2, "cluster":"east", "namespace":"prod", "source":WATCH_FLOW.source,
        "event_id":event_id, "at_ms":at_ms, "protocol":"TCP",
        "caller":caller,
        "service":{"vip":"10.96.0.42:80", "service_uid":service_uid},
        "backend":backend
    })
}

fn pod_endpoint(pod_uid: &str) -> Value {
    json!({"pod_uid":pod_uid, "instance":"192.0.2.8:8080"})
}

#[test]
fn batch_as_of_mixes_recent_exact_expiry_expired_and_replays_in_first_seen_order() {
    let (mut services, mut pods) = separate_caller();
    services["watch"] = json!([pair(1200)]);
    let mut adjacent = cut(400);
    adjacent["observed_ms"] = json!(400);
    pods["watch"] = json!([adjacent, cut(1200)]);
    let capture = replay(&[services], &[pods]);
    let links = capture.register(&[LOGS, TRACES]).unwrap();

    let (_root, mut pool) = setup();
    let backend = peer(&mut pool, &[]);
    let id = backend.series_id;
    commit(
        &mut pool,
        vec![backend],
        &[12, 14, 200, 1014, 1015].map(|ms| (id, ms, ms as f64)),
    );

    let auth = Grant {
        generations: BTreeMap::from([("svc-a", BTreeSet::from(["pod-c"]))]),
        ..watch_grant()
    };
    let ev_recent = watch_event(
        "obs-recent-200",
        200,
        "svc-a",
        pod_endpoint("pod-a"),
        peer_endpoint(),
    );
    let ev_exact = watch_event(
        "obs-exact-14",
        14,
        "svc-a",
        pod_endpoint("pod-a"),
        peer_endpoint(),
    );
    let ev_expired = watch_event(
        "obs-expired-12",
        12,
        "svc-a",
        pod_endpoint("pod-a"),
        peer_endpoint(),
    );
    let b_recent = one(ev_recent.clone());
    let b_recent_replay = serde_json::to_vec_pretty(&[ev_recent]).unwrap();
    let b_exact = one(ev_exact.clone());
    let b_exact_replay = serde_json::to_vec_pretty(&[ev_exact]).unwrap();
    let b_expired = one(ev_expired);
    let inputs = [
        b_recent.as_slice(),
        b_exact.as_slice(),
        b_expired.as_slice(),
        b_recent_replay.as_slice(),
        b_exact_replay.as_slice(),
    ];

    let batch = links
        .observed_as_of(1014, 1)
        .resolve_batch(&auth, WATCH_FLOW, &pool, &inputs, Signals::Both, MAX)
        .unwrap();
    let expected_watermark = ReadWatermark::new(Epoch::FIRST, TabletSeq::FIRST);
    assert_eq!(batch.scope, OWNER.scope);
    assert_eq!(batch.cluster, "east");
    assert_eq!(batch.namespace, "prod");
    assert_eq!(batch.tablet, TABLET);
    assert_eq!(batch.watermark, expected_watermark);
    assert_eq!(batch.entries.len(), 3);

    let expected = [
        (vec![0, 3], 200, 1200, true, false, "recent"),
        (vec![1, 4], 14, 1014, false, true, "expired"),
        (vec![2], 12, 1012, false, true, "expired"),
    ];
    for (entry, (indices, ts, expires, recent, expired, status)) in
        batch.entries.iter().zip(expected)
    {
        assert_eq!(entry.source_indices, indices);
        let single = links
            .observed_as_of(1014, 1)
            .resolve(
                &auth,
                WATCH_FLOW,
                &pool,
                inputs[indices[0]],
                Signals::Both,
                MAX,
            )
            .unwrap();
        assert_eq!(entry.observation, single);
        assert_eq!(entry.observation.recency.last_observed_ms, ts);
        assert_eq!(entry.observation.recency.as_of_ms, 1014);
        assert_eq!(entry.observation.recency.expires_at_ms, expires);
        assert_eq!(entry.observation.recency.is_recent(), recent);
        assert_eq!(entry.observation.recency.is_expired(), expired);
        assert_eq!(
            serde_json::to_value(&entry.observation.recency.status).unwrap(),
            status
        );
        // Each historical witness remains strictly scoped to [at, at + 1).
        assert_eq!(entry.observation.historical.watermark, expected_watermark);
        assert!(entry.observation.historical.gaps.is_empty());
        assert_eq!(entry.observation.historical.conditions.len(), 2);
        for (condition, binding) in entry
            .observation
            .historical
            .conditions
            .iter()
            .zip([LOGS, TRACES])
        {
            assert_eq!(condition.service_uid, "svc-a");
            assert_eq!(condition.inferred_via, "observed_via_service");
            assert_eq!(condition.link.owner, OWNER);
            assert_eq!(condition.link.pod_uid, "pod-c");
            assert_eq!(condition.link.binding, binding);
            assert_eq!(condition.link.window, range(ts, ts + 1));
            assert_eq!(
                (
                    condition.link.confirmed_by.series_id,
                    condition.link.confirmed_by.timestamp_ms,
                ),
                (id, ts)
            );
        }
    }

    // One millisecond earlier, at = 14 is still Recent while at = 12 stays Expired.
    let earlier = links
        .observed_as_of(1013, 1)
        .resolve_batch(
            &auth,
            WATCH_FLOW,
            &pool,
            &[b_exact.as_slice(), b_expired.as_slice()],
            Signals::Logs,
            MAX,
        )
        .unwrap();
    assert!(earlier.entries[0].observation.recency.is_recent());
    assert!(earlier.entries[1].observation.recency.is_expired());
    assert_eq!(
        earlier.entries[0].observation,
        links
            .observed_as_of(1013, 1)
            .resolve(&auth, WATCH_FLOW, &pool, &b_exact, Signals::Logs, MAX)
            .unwrap()
    );
    assert_eq!(
        earlier.entries[1].observation,
        links
            .observed_as_of(1013, 1)
            .resolve(&auth, WATCH_FLOW, &pool, &b_expired, Signals::Logs, MAX)
            .unwrap()
    );

    // Existing resolve_observed_batch remains intact on the same inputs.
    let legacy = links
        .resolve_observed_batch(&auth, WATCH_FLOW, &pool, &inputs, Signals::Both, MAX)
        .unwrap();
    assert_eq!(legacy.entries.len(), 3);
    for (old_entry, as_of_entry) in legacy.entries.iter().zip(&batch.entries) {
        assert_eq!(old_entry.source_indices, as_of_entry.source_indices);
        assert_eq!(old_entry.plan, as_of_entry.observation.historical);
    }

    let printed = serde_json::to_string(&batch).unwrap();
    for private in [
        "export-a",
        "obs-recent-200",
        "obs-exact-14",
        "obs-expired-12",
        "caller",
        "event_id",
        "instance",
        "192.0.2.",
        "10.96.",
        "slice-a",
        "peer",
        "http_requests_total",
        "never-export-this",
        "://",
    ] {
        assert!(!printed.contains(private), "{private}");
    }
}

#[test]
fn batch_as_of_separates_expired_caller_gap_membership_gap_and_recent_and_matches_single() {
    let (_root, mut pool) = setup();
    let backend_c = peer(&mut pool, &[]);
    let alias_ab = define(&mut pool, OWNER.scope, &[]);
    let (c, ab) = (backend_c.series_id, alias_ab.series_id);
    commit(
        &mut pool,
        vec![backend_c, alias_ab],
        &[
            (c, 16, 1.0),
            (c, 1016, 2.0),
            (c, 1030, 3.0),
            (ab, 16, 4.0),
            (ab, 1016, 5.0),
            (ab, 1030, 6.0),
        ],
    );

    // Caller continuity break: pod-a is deleted at 1020 and pod-b takes its
    // address at 1028, while svc-a -> pod-c stays continuous through 1040.
    let (mut services, mut pods) = separate_caller();
    pods["watch"] = first(POD_WATCH)["watch"].clone();
    pods["watch"][1]["through_ms"] = json!(1020);
    pods["watch"][1]["observed_ms"] = json!(1020);
    pods["watch"][2]["through_ms"] = json!(1028);
    pods["watch"][2]["observed_ms"] = json!(1028);
    pods["watch"][3]["through_ms"] = json!(1040);
    pods["watch"][3]["observed_ms"] = json!(1041);
    services["watch"] = json!([pair(1040)]);

    let caller_capture = replay(&[services], std::slice::from_ref(&pods));
    let caller_links = caller_capture.register(&[LOGS]).unwrap();
    let auth = watch_grant();

    let caller_expired = one(watch_event(
        "c-exp",
        16,
        "svc-a",
        pod_endpoint("pod-a"),
        peer_endpoint(),
    ));
    let caller_broken = one(watch_event(
        "c-gap",
        1016,
        "svc-a",
        pod_endpoint("pod-a"),
        peer_endpoint(),
    ));
    let caller_recent = one(watch_event(
        "c-ok",
        1030,
        "svc-a",
        pod_endpoint("pod-b"),
        peer_endpoint(),
    ));
    let caller_inputs = [
        caller_broken.as_slice(),
        caller_expired.as_slice(),
        caller_recent.as_slice(),
    ];
    let caller_batch = caller_links
        .observed_as_of(1030, 1)
        .resolve_batch(&auth, WATCH_FLOW, &pool, &caller_inputs, Signals::Logs, MAX)
        .unwrap();
    assert_eq!(caller_batch.entries.len(), 3);
    for (idx, (entry, expected_status)) in caller_batch
        .entries
        .iter()
        .zip(["unknown_caller_continuity", "expired", "recent"])
        .enumerate()
    {
        assert_eq!(entry.source_indices, vec![idx]);
        assert_eq!(
            serde_json::to_value(&entry.observation.recency.status).unwrap(),
            expected_status
        );
        assert_eq!(
            entry.observation,
            caller_links
                .observed_as_of(1030, 1)
                .resolve(
                    &auth,
                    WATCH_FLOW,
                    &pool,
                    caller_inputs[idx],
                    Signals::Logs,
                    MAX,
                )
                .unwrap()
        );
    }

    // Membership continuity break: pod-c calls continuously while slice-a
    // moves from pod-a to pod-b at 1020..1028.
    let mut services = first(SERVICE_WATCH);
    let mut slice = services["endpoint_slices"]["list"]["items"][0].clone();
    slice["apiVersion"] = json!("discovery.k8s.io/v1");
    slice["kind"] = json!("EndpointSlice");
    slice["metadata"]["resourceVersion"] = json!("replaced");
    slice["endpoints"][0]["targetRef"]["uid"] = json!("pod-b");
    services["watch"] = json!([pair(1020), pair(1028), pair(1040)]);
    services["watch"][1]["endpoint_slices"]["events"] = json!([{"type":"MODIFIED","object":slice}]);
    let member_capture = replay(&[services], &[pods]);
    let member_links = member_capture.register(&[LOGS]).unwrap();

    let member_expired = one(watch_event(
        "m-exp",
        16,
        "svc-a",
        peer_endpoint(),
        pod_endpoint("pod-a"),
    ));
    let member_broken = one(watch_event(
        "m-gap",
        1016,
        "svc-a",
        peer_endpoint(),
        pod_endpoint("pod-a"),
    ));
    let member_recent = one(watch_event(
        "m-ok",
        1030,
        "svc-a",
        peer_endpoint(),
        pod_endpoint("pod-b"),
    ));
    let member_inputs = [
        member_broken.as_slice(),
        member_expired.as_slice(),
        member_recent.as_slice(),
    ];
    let member_batch = member_links
        .observed_as_of(1030, 1)
        .resolve_batch(&auth, WATCH_FLOW, &pool, &member_inputs, Signals::Logs, MAX)
        .unwrap();
    assert_eq!(member_batch.entries.len(), 3);
    for (idx, (entry, expected_status)) in member_batch
        .entries
        .iter()
        .zip(["unknown_membership_continuity", "expired", "recent"])
        .enumerate()
    {
        assert_eq!(entry.source_indices, vec![idx]);
        assert_eq!(
            serde_json::to_value(&entry.observation.recency.status).unwrap(),
            expected_status
        );
        assert_eq!(
            entry.observation,
            member_links
                .observed_as_of(1030, 1)
                .resolve(
                    &auth,
                    WATCH_FLOW,
                    &pool,
                    member_inputs[idx],
                    Signals::Logs,
                    MAX,
                )
                .unwrap()
        );
    }
}

#[test]
fn batch_as_of_groups_continuity_and_metric_lookups_under_shared_budget() {
    let (mut services, mut pods) = separate_caller();
    services["watch"] = json!([pair(1200)]);
    let mut adjacent = cut(400);
    adjacent["observed_ms"] = json!(400);
    pods["watch"] = json!([adjacent, cut(1200)]);
    let capture = replay(&[services], &[pods]);
    let links = capture.register(&[LOGS, TRACES]).unwrap();

    let (_root, mut pool) = setup();
    let backend = peer(&mut pool, &[]);
    let id = backend.series_id;
    commit(&mut pool, vec![backend], &[(id, 14, 1.0), (id, 200, 2.0)]);

    let auth = Grant {
        generations: BTreeMap::from([("svc-a", BTreeSet::from(["pod-c"]))]),
        ..watch_grant()
    };
    // Three distinct event_ids sharing caller pod-a and service svc-a -> pod-c;
    // the first two share the exact metric witness target (svc-a, pod-c, 14).
    let ev0 = one(watch_event(
        "grp-14-a",
        14,
        "svc-a",
        pod_endpoint("pod-a"),
        peer_endpoint(),
    ));
    let ev1 = one(watch_event(
        "grp-14-b",
        14,
        "svc-a",
        pod_endpoint("pod-a"),
        peer_endpoint(),
    ));
    let ev2 = one(watch_event(
        "grp-200",
        200,
        "svc-a",
        pod_endpoint("pod-a"),
        peer_endpoint(),
    ));
    let inputs = [ev0.as_slice(), ev1.as_slice(), ev2.as_slice()];

    let single_items = (1..=64)
        .find(|&items| {
            links
                .observed_as_of(1013, 1)
                .resolve(
                    &auth,
                    WATCH_FLOW,
                    &pool,
                    &ev0,
                    Signals::Both,
                    Budget {
                        max_items: items,
                        ..MAX
                    },
                )
                .is_ok()
        })
        .unwrap();
    assert_eq!(single_items, 20);

    // Grouping reuses one caller walk, one [14, 1014) service scan, and only
    // 2 tablet metric queries for 3 entries, while charging all 6 emitted links.
    let exact = Budget {
        max_queries: 2,
        max_fanout: 1,
        max_items: single_items,
        links: LinkBudget {
            max_samples: 2,
            max_links: 6,
            ..MAX.links
        },
        ..MAX
    };
    let batch = links
        .observed_as_of(1013, 1)
        .resolve_batch(&auth, WATCH_FLOW, &pool, &inputs, Signals::Both, exact)
        .unwrap();
    assert_eq!(batch.entries.len(), 3);
    assert_eq!(
        batch.entries[0].observation.historical,
        batch.entries[1].observation.historical
    );
    assert!(batch
        .entries
        .iter()
        .all(|entry| entry.observation.recency.is_recent()));

    for low in [
        Budget {
            max_queries: 1,
            ..exact
        },
        Budget {
            max_fanout: 0,
            ..exact
        },
        Budget {
            max_items: single_items - 1,
            ..exact
        },
        Budget {
            lookup_bytes: 1,
            ..exact
        },
        Budget {
            links: LinkBudget {
                max_samples: 1,
                ..exact.links
            },
            ..exact
        },
        Budget {
            links: LinkBudget {
                max_links: 5,
                ..exact.links
            },
            ..exact
        },
        Budget {
            links: LinkBudget {
                timeout: Duration::ZERO,
                ..exact.links
            },
            ..exact
        },
    ] {
        assert_eq!(
            links.observed_as_of(1013, 1).resolve_batch(
                &auth,
                WATCH_FLOW,
                &pool,
                &inputs,
                Signals::Both,
                low
            ),
            Err(LinkError::Budget)
        );
    }

    let too_many = vec![ev0.as_slice(); 257];
    assert_eq!(
        links.observed_as_of(1013, 1).resolve_batch(
            &auth,
            WATCH_FLOW,
            &pool,
            &too_many,
            Signals::Logs,
            MAX
        ),
        Err(LinkError::Budget)
    );
    let mut pad_a = vec![b' '; 140 << 10];
    pad_a.extend_from_slice(&ev0);
    let mut pad_b = vec![b' '; 140 << 10];
    pad_b.extend_from_slice(&ev2);
    assert_eq!(
        links.observed_as_of(1013, 1).resolve_batch(
            &auth,
            WATCH_FLOW,
            &pool,
            &[pad_a.as_slice(), pad_b.as_slice()],
            Signals::Logs,
            MAX,
        ),
        Err(LinkError::Budget)
    );
}

#[test]
fn batch_as_of_rejects_revoked_grants_invalid_window_or_ttl_and_late_item_errors() {
    let (mut services, mut pods) = separate_caller();
    services["watch"] = json!([pair(1200)]);
    pods["watch"] = json!([cut(1200)]);
    let capture = replay(&[services], &[pods]);
    let links = capture.register(&[LOGS]).unwrap();

    let (_root, mut pool) = setup();
    let backend = peer(&mut pool, &[]);
    let c = backend.series_id;
    commit(&mut pool, vec![backend], &[(c, 14, 1.0)]);

    let good = one(watch_event(
        "ok-14",
        14,
        "svc-a",
        pod_endpoint("pod-a"),
        peer_endpoint(),
    ));
    let late = one(watch_event(
        "late-20",
        20,
        "svc-a",
        pod_endpoint("pod-a"),
        peer_endpoint(),
    ));
    let missing_tablet = || Grant {
        tablet: TabletId(99),
        generations: BTreeMap::from([("svc-a", BTreeSet::from(["pod-c"]))]),
        ..watch_grant()
    };

    assert_eq!(
        ServiceLinks::default().observed_as_of(30, 1).resolve_batch(
            &missing_tablet(),
            WATCH_FLOW,
            &pool,
            &[good.as_slice()],
            Signals::Logs,
            MAX,
        ),
        Err(LinkError::Disabled)
    );
    assert_eq!(
        links.observed_as_of(30, 1).resolve_batch(
            &missing_tablet(),
            WATCH_FLOW,
            &pool,
            &[],
            Signals::Logs,
            MAX,
        ),
        Err(LinkError::InvalidInput)
    );
    // Invalid TTL or as_of_ms earlier than the last item fails before storage.
    for (ms, ttl) in [(19, 1), (30, 0), (30, 3601), (30, u32::MAX)] {
        assert_eq!(
            links.observed_as_of(ms, ttl).resolve_batch(
                &missing_tablet(),
                WATCH_FLOW,
                &pool,
                &[good.as_slice(), late.as_slice()],
                Signals::Logs,
                MAX,
            ),
            Err(LinkError::InvalidInput)
        );
    }

    // Both grants must cover [at, as_of_ms] even after expiry, before tablet access.
    for ms in [30, 1020] {
        assert_eq!(
            links.observed_as_of(ms, 1).resolve_batch(
                &missing_tablet(),
                WATCH_FLOW,
                &pool,
                &[good.as_slice(), late.as_slice()],
                Signals::Logs,
                MAX,
            ),
            Err(LinkError::Unavailable)
        );
        for revoked_source in [
            FlowGrant {
                until_ms: ms,
                ..WATCH_FLOW
            },
            FlowGrant {
                from_ms: 15,
                ..WATCH_FLOW
            },
            FlowGrant {
                callers: &[],
                ..WATCH_FLOW
            },
            FlowGrant {
                services: &[],
                ..WATCH_FLOW
            },
            FlowGrant {
                slices: &[],
                ..WATCH_FLOW
            },
            FlowGrant {
                backends: &[],
                ..WATCH_FLOW
            },
        ] {
            assert_eq!(
                links.observed_as_of(ms, 1).resolve_batch(
                    &missing_tablet(),
                    revoked_source,
                    &pool,
                    &[good.as_slice(), late.as_slice()],
                    Signals::Logs,
                    MAX,
                ),
                Err(LinkError::Forbidden)
            );
        }
        for revoked_grant in [
            Grant {
                window: range(8, ms),
                ..missing_tablet()
            },
            Grant {
                window: range(15, 1200),
                ..missing_tablet()
            },
            Grant {
                generations: BTreeMap::from([("svc-a", BTreeSet::from(["pod-a"]))]),
                ..missing_tablet()
            },
        ] {
            assert_eq!(
                links.observed_as_of(ms, 1).resolve_batch(
                    &revoked_grant,
                    WATCH_FLOW,
                    &pool,
                    &[good.as_slice(), late.as_slice()],
                    Signals::Logs,
                    MAX,
                ),
                Err(LinkError::Forbidden)
            );
        }
    }

    // Unbound signal and conflicting duplicate event_id fail closed before storage.
    assert_eq!(
        links.observed_as_of(30, 1).resolve_batch(
            &missing_tablet(),
            WATCH_FLOW,
            &pool,
            &[good.as_slice(), late.as_slice()],
            Signals::Both,
            MAX,
        ),
        Err(LinkError::Unbound)
    );
    let conflict = one(watch_event(
        "ok-14",
        20,
        "svc-a",
        pod_endpoint("pod-a"),
        peer_endpoint(),
    ));
    assert_eq!(
        links.observed_as_of(30, 1).resolve_batch(
            &missing_tablet(),
            WATCH_FLOW,
            &pool,
            &[good.as_slice(), conflict.as_slice()],
            Signals::Logs,
            MAX,
        ),
        Err(LinkError::Unknown)
    );

    // Revoking a later Service generation encountered during continuity review
    // rejects the whole batch with Forbidden.
    let mut recreated_services = first(SERVICE_WATCH);
    recreated_services["watch"] = json!([pair(20), pair(28), pair(40)]);
    for (stream, api, kind, uid) in [
        ("services", "v1", "Service", "svc-b"),
        (
            "endpoint_slices",
            "discovery.k8s.io/v1",
            "EndpointSlice",
            "slice-b",
        ),
    ] {
        let mut old = recreated_services[stream]["list"]["items"][0].clone();
        old["apiVersion"] = json!(api);
        old["kind"] = json!(kind);
        let mut replacement = old.clone();
        replacement["metadata"]["uid"] = json!(uid);
        if stream == "endpoint_slices" {
            replacement["metadata"]["ownerReferences"][0]["uid"] = json!("svc-b");
        }
        recreated_services["watch"][1][stream]["events"] = json!([
            {"type":"DELETED","object":old}, {"type":"ADDED","object":replacement}
        ]);
    }
    let mut single_pod = first(POD_WATCH);
    single_pod["watch"] = json!([cut(40)]);
    let recreated_capture = replay(&[recreated_services], &[single_pod]);
    let recreated_links = recreated_capture.register(&[LOGS]).unwrap();
    let old_ev = one(watch_event(
        "gen-old",
        16,
        "svc-a",
        pod_endpoint("pod-a"),
        pod_endpoint("pod-a"),
    ));
    let revoked_gen_grant = Grant {
        tablet: TabletId(99),
        generations: BTreeMap::from([("svc-a", BTreeSet::from(["pod-a"]))]),
        ..watch_grant()
    };
    assert_eq!(
        recreated_links.observed_as_of(30, 1).resolve_batch(
            &revoked_gen_grant,
            WATCH_FLOW,
            &pool,
            &[old_ev.as_slice()],
            Signals::Logs,
            MAX,
        ),
        Err(LinkError::Forbidden)
    );
    let recreated_missing = Grant {
        tablet: TabletId(99),
        ..watch_grant()
    };
    for denied in [
        FlowGrant {
            services: &["svc-a"],
            ..WATCH_FLOW
        },
        FlowGrant {
            slices: &["slice-a"],
            ..WATCH_FLOW
        },
    ] {
        assert_eq!(
            recreated_links.observed_as_of(30, 1).resolve_batch(
                &recreated_missing,
                denied,
                &pool,
                &[old_ev.as_slice()],
                Signals::Logs,
                MAX,
            ),
            Err(LinkError::Forbidden)
        );
    }

    // Uncommitted sample on the last item rejects the whole batch; committing
    // publishes the shared watermark; stale NaN rejects; fencing returns Unavailable.
    let auth = Grant {
        generations: BTreeMap::from([("svc-a", BTreeSet::from(["pod-c"]))]),
        ..watch_grant()
    };
    let next = submit(&mut pool, vec![], &[(c, 20, 2.0)]).unwrap();
    assert_eq!(
        links.observed_as_of(30, 1).resolve_batch(
            &auth,
            WATCH_FLOW,
            &pool,
            &[good.as_slice(), late.as_slice()],
            Signals::Logs,
            MAX,
        ),
        Err(LinkError::Unknown)
    );
    pool.advance_committed_seq(TABLET, Epoch::FIRST, next)
        .unwrap();
    let committed = links
        .observed_as_of(30, 1)
        .resolve_batch(
            &auth,
            WATCH_FLOW,
            &pool,
            &[good.as_slice(), late.as_slice()],
            Signals::Logs,
            MAX,
        )
        .unwrap();
    assert_eq!(committed.watermark, ReadWatermark::new(Epoch::FIRST, next));
    assert_eq!(committed.entries.len(), 2);
    assert!(committed
        .entries
        .iter()
        .all(|entry| entry.observation.historical.watermark == committed.watermark));

    let stale = f64::from_bits(hourwing_promql::STALE_NAN);
    commit(&mut pool, vec![], &[(c, 20, stale)]);
    assert_eq!(
        links.observed_as_of(30, 1).resolve_batch(
            &auth,
            WATCH_FLOW,
            &pool,
            &[good.as_slice(), late.as_slice()],
            Signals::Logs,
            MAX,
        ),
        Err(LinkError::Unknown)
    );
    pool.fence_tablet(TABLET, Epoch(2)).unwrap();
    assert_eq!(
        links.observed_as_of(30, 1).resolve_batch(
            &auth,
            WATCH_FLOW,
            &pool,
            &[good.as_slice(), late.as_slice()],
            Signals::Logs,
            MAX,
        ),
        Err(LinkError::Unavailable)
    );

    // Contradictory witness label on the last item rejects the whole batch.
    for label in [
        ("k8s_pod_uid", "pod-a"),
        ("k8s_service_uid", "svc-b"),
        ("node_uid", "another-node"),
    ] {
        let (_root, mut bad_pool) = setup();
        let clean = peer(&mut bad_pool, &[("pod_uid", "pod-c")]);
        let bad = peer(&mut bad_pool, &[label]);
        let (sc, sb) = (clean.series_id, bad.series_id);
        commit(
            &mut bad_pool,
            vec![clean, bad],
            &[(sc, 14, 1.0), (sb, 20, 2.0)],
        );
        assert_eq!(
            links.observed_as_of(30, 1).resolve_batch(
                &auth,
                WATCH_FLOW,
                &bad_pool,
                &[good.as_slice(), late.as_slice()],
                Signals::Logs,
                MAX,
            ),
            Err(LinkError::Forbidden)
        );
    }

    // Overflowing expires_at_ms fails InvalidInput before touching storage.
    let at = i64::MAX - 500;
    let mut ov_services = first(SERVICE_WATCH);
    let mut ov_pods = first(POD_WATCH);
    for list in [&mut ov_services, &mut ov_pods] {
        list["requested_ms"] = json!(at - 2);
        list["observed_ms"] = json!(at - 1);
    }
    ov_services["watch"] = json!([pair(at + 10)]);
    ov_pods["watch"] = json!([cut(at + 10)]);
    let ov_capture = replay(&[ov_services], &[ov_pods]);
    let ov_links = ov_capture.register(&[LOGS]).unwrap();
    let ov_grant = Grant {
        window: range(at, i64::MAX),
        tablet: TabletId(99),
        ..watch_grant()
    };
    let ov_source = FlowGrant {
        from_ms: at,
        until_ms: i64::MAX,
        ..WATCH_FLOW
    };
    let ov_row = one(watch_event(
        "ov-max",
        at,
        "svc-a",
        pod_endpoint("pod-a"),
        pod_endpoint("pod-a"),
    ));
    assert_eq!(
        ov_links.observed_as_of(at, 1).resolve_batch(
            &ov_grant,
            ov_source,
            &pool,
            &[ov_row.as_slice()],
            Signals::Logs,
            MAX,
        ),
        Err(LinkError::InvalidInput)
    );
}
