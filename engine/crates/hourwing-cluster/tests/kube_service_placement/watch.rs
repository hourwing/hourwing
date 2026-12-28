// SPDX-License-Identifier: Apache-2.0
//! Replay native local exports through the same placement read and tablet
//! fixtures as the snapshot tests.

use super::demo::placement::watch::{Export, Limits, Source};
use super::*;

const SERVICE_WATCH: &[u8] = include_bytes!("../../examples/kube_service_watch/capture.json");
const POD_WATCH: &[u8] = include_bytes!("../../examples/kube_entity_watch/capture.json");

fn export(bytes: &[u8]) -> Export<'static, '_> {
    Export {
        source: Source {
            owner: OWNER,
            issuer: "local",
        },
        sample_clock: "tablet-ms",
        bytes,
    }
}

fn captures() -> (Vec<Value>, Vec<Value>) {
    (
        serde_json::from_slice(SERVICE_WATCH).unwrap(),
        serde_json::from_slice(POD_WATCH).unwrap(),
    )
}

fn initial_lists() -> (Value, Value) {
    let (mut services, mut pods) = captures();
    (services.remove(0), pods.remove(0))
}

fn replay(services: &[Value], pods: &[Value]) -> Capture<'static> {
    Capture::import_watch(
        export(&serde_json::to_vec(services).unwrap()),
        export(&serde_json::to_vec(pods).unwrap()),
        Limits::MAX,
    )
    .unwrap()
}

fn access() -> Grant<'static> {
    let mut auth = grant().unwrap();
    auth.generations = BTreeMap::from([
        ("svc-a", BTreeSet::from([("pod-a", "node-a")])),
        ("svc-b", BTreeSet::from([("pod-b", "node-b")])),
    ]);
    auth
}

fn cut(through: i64, observed: i64) -> Value {
    json!({"continuous":true, "through_ms":through, "observed_ms":observed, "events":[]})
}

fn batch(at: i64, events: &[Value]) -> Value {
    let mut slices = cut(at, at);
    slices["events"] = json!(events);
    json!({"services":cut(at, at), "endpoint_slices":slices})
}

fn change(slice: &Value, version: &str, endpoints: &[Value]) -> Value {
    let mut object = slice.clone();
    object["apiVersion"] = json!("discovery.k8s.io/v1");
    object["kind"] = json!("EndpointSlice");
    object["metadata"]["resourceVersion"] = json!(version);
    object["endpoints"] = json!(endpoints);
    json!({"type":"MODIFIED", "object":object})
}

fn empty(from: i64, until: i64, uid: &str) -> Value {
    json!({
        "from_ms":from, "until_ms":until, "status":"known_empty",
        "service_uid":uid, "inferred_via":"endpoint_slice"
    })
}

#[test]
fn initial_lists_match_snapshot_placement_only_after_both_watches_prove_progress() {
    let (mut services, mut pods) = initial_lists();
    services["services"]["list"]["items"][0]["metadata"]["uid"] = json!("service-1");
    services["endpoint_slices"]["list"]["items"][0]["metadata"]["ownerReferences"][0]["uid"] =
        json!("service-1");
    services["watch"] = json!([batch(22, &[])]);
    pods["watch"] = json!([cut(20, 21)]);
    let (_root, pool, _) = setup();
    let auth = grant().unwrap();
    let snapshot = Capture::import(OWNER, SERVICES, PODS).unwrap();
    let mut services = [services];
    let mut pods = [pods];
    assert_eq!(
        read(&replay(&services, &pods), &auth, &pool, 8, 22),
        read(&snapshot, &auth, &pool, 8, 22)
    );
    let cuts = pods[0]["watch"].take();
    pods[0]["watch"] = json!([]);
    assert_eq!(
        read(&replay(&services, &pods), &auth, &pool, 8, 22)["segments"],
        json!([unknown(8, 22)])
    );
    pods[0]["watch"] = cuts;
    services[0]["watch"] = json!([]);
    assert_eq!(
        read(&replay(&services, &pods), &auth, &pool, 8, 22)["segments"],
        json!([unknown(8, 22)])
    );
}

fn rolling_lists() -> (Value, Value) {
    let (mut services, mut pods) = initial_lists();
    let mut next = pods["lists"][3]["items"][0].clone();
    next["metadata"]["name"] = json!("worker-d");
    next["metadata"]["uid"] = json!("node-d");
    pods["lists"][3]["items"].as_array_mut().unwrap().push(next);
    let mut member = |name: &str, uid: &str, ip: &str, worker: &str, target: &str| {
        let mut pod = pods["lists"][0]["items"][0].clone();
        pod["metadata"]["name"] = json!(name);
        pod["metadata"]["uid"] = json!(uid);
        pod["spec"]["nodeName"] = json!(worker);
        pod["status"]["podIP"] = json!(ip);
        pods["lists"][0]["items"].as_array_mut().unwrap().push(pod);
        let mut binding = pods["confirmed_bindings"][0].clone();
        binding["metadata"]["name"] = json!(name);
        binding["metadata"]["uid"] = json!(uid);
        binding["target"]["name"] = json!(worker);
        binding["target"]["uid"] = json!(target);
        pods["confirmed_bindings"]
            .as_array_mut()
            .unwrap()
            .push(binding);
        json!({
            "addresses":[ip], "targetRef":{"kind":"Pod","namespace":"prod","name":name,"uid":uid}
        })
    };
    let c = member("peer", "pod-c", "192.0.2.9", "worker", "node-a");
    let d = member("next", "pod-d", "192.0.2.10", "worker-d", "node-d");
    pods["watch"] = json!([cut(20, 21)]);

    // Both Slices advertise A. Count it once, and keep C on the same Node.
    let items = services["endpoint_slices"]["list"]["items"]
        .as_array_mut()
        .unwrap();
    let mut duplicate = items[0].clone();
    duplicate["metadata"]["name"] = json!("checkout-2");
    duplicate["metadata"]["uid"] = json!("slice-extra");
    items.push(duplicate.clone());
    items[0]["endpoints"]
        .as_array_mut()
        .unwrap()
        .push(c.clone());
    duplicate["apiVersion"] = json!("discovery.k8s.io/v1");
    duplicate["kind"] = json!("EndpointSlice");
    let remove = json!({"type":"DELETED", "object":duplicate});
    let overlap = change(&items[0], "middle", &[c, d.clone()]);
    let last = change(&items[0], "a", &[d]);
    services["watch"] = json!([
        batch(12, &[]),
        batch(14, &[remove, overlap]),
        batch(16, &[]),
        batch(17, &[last]),
        batch(20, &[])
    ]);
    (services, pods)
}

#[test]
fn initial_list_overlap_and_rollout_deduplicate_per_interval_and_share_one_budget() {
    let (services, mut pods) = rolling_lists();
    let services = [services];
    let source = replay(&services, std::slice::from_ref(&pods));
    let mut auth = access();
    auth.generations
        .get_mut("svc-a")
        .unwrap()
        .extend([("pod-c", "node-a"), ("pod-d", "node-d")]);
    let (_root, mut pool, a) = setup();
    let peer = define(
        &mut pool,
        OWNER.scope,
        &[
            ("pod", "peer"),
            ("instance", "192.0.2.9:8080"),
            ("node_uid", "node-a"),
        ],
    );
    let next = define(
        &mut pool,
        OWNER.scope,
        &[
            ("pod", "next"),
            ("instance", "192.0.2.10:8080"),
            ("node_uid", "node-d"),
        ],
    );
    let (c, d) = (peer.series_id, next.series_id);
    commit(
        &mut pool,
        vec![peer, next],
        &[
            (c, 11, 1.0),
            (c, 14, 2.0),
            (c, 16, 3.0),
            (d, 13, 4.0),
            (d, 15, 5.0),
            (d, 17, 6.0),
        ],
    );
    let exact = Budget {
        max_fanout: 2,
        max_paths: 5,
        max_series: 5,
        max_points: 5,
        ..MAX
    };
    let query = |budget| source.read(CALLER, &auth, &pool, 8, 22, budget);
    let bytes = query(exact).unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes).unwrap()["segments"],
        json!([
            unknown(8, 10),
            candidates(
                10,
                12,
                "svc-a",
                &[node(
                    "node-a",
                    &[witnessed("pod-a", a, 10), witnessed("pod-c", c, 11)]
                )]
            ),
            unknown(12, 14),
            candidates(
                14,
                16,
                "svc-a",
                &[
                    node("node-a", &[witnessed("pod-c", c, 14)]),
                    node("node-d", &[witnessed("pod-d", d, 15)])
                ]
            ),
            unknown(16, 17),
            candidates(
                17,
                20,
                "svc-a",
                &[node("node-d", &[witnessed("pod-d", d, 17)])]
            ),
            unknown(20, 22)
        ])
    );
    for low in [
        Budget {
            max_fanout: 1,
            ..exact
        },
        Budget {
            max_paths: 4,
            ..exact
        },
        Budget {
            max_series: 4,
            ..exact
        },
        Budget {
            max_points: 4,
            ..exact
        },
        Budget {
            max_output_bytes: bytes.len() - 1,
            ..exact
        },
    ] {
        assert!(matches!(query(low), Err(ContextError::Budget(_))));
    }
    // Missing proof for one of two members forbids reporting a subset.
    pods["confirmed_bindings"][1]["target"]["uid"] = Value::Null;
    let partial = replay(&services, &[pods]);
    assert_eq!(
        read(&partial, &auth, &pool, 10, 17)["segments"],
        json!([unknown(10, 17)])
    );
    // A proven target without authorization must reject even before a pin.
    auth.generations
        .get_mut("svc-a")
        .unwrap()
        .remove(&("pod-d", "node-d"));
    auth.tablet = TabletId(99);
    assert_eq!(
        source.read(CALLER, &auth, &pool, 8, 22, MAX),
        Err(ContextError::Forbidden)
    );
}

#[test]
fn recreated_names_and_reused_ip_follow_the_binding_and_committed_witness_after_reopen() {
    let (services, mut pods) = captures();
    // The existing Pod events replace checkout-pod on the same IP. Recreate
    // worker under a new Node UID too, keeping its name and opaque version.
    let mut old = pods[0]["lists"][3]["items"][0].clone();
    old["kind"] = json!("Node");
    old["apiVersion"] = json!("v1");
    let mut new = old.clone();
    new["metadata"]["uid"] = json!("node-b");
    let replacement = &mut pods[0]["watch"][2];
    replacement["events"].as_array_mut().unwrap().extend([
        json!({"type":"DELETED", "object":old}),
        json!({"type":"ADDED", "object":new}),
    ]);
    replacement["confirmed_bindings"][0]["target"]["uid"] = json!("node-b");
    let source = replay(&services, &pods);
    let mut auth = access();
    let (root, mut pool, id) = setup();
    let seq = submit(
        &mut pool,
        vec![],
        &[
            (id, 16, 1.0),
            (id, 29, 2.0),
            (id, 30, f64::from_bits(hourwing_promql::STALE_NAN)),
            (id, 32, 3.0),
            (id, 33, 4.0),
        ],
    )
    .unwrap();
    // The label-only Pod revision lacks a matching version until 16.
    // The two Service watches progress independently to 20, 33 and 40.
    let expected = |first, second| {
        json!([
            unknown(8, 16),
            candidates(
                16,
                20,
                "svc-a",
                &[node("node-a", &[witnessed("pod-a", id, first)])]
            ),
            unknown(20, 30),
            candidates(
                30,
                33,
                "svc-b",
                &[node("node-b", &[witnessed("pod-b", id, second)])]
            ),
            unknown(33, 37),
            empty(37, 40, "svc-b"),
            unknown(40, 42)
        ])
    };
    let before = read(&source, &auth, &pool, 8, 42);
    assert_eq!(before["segments"], expected(19, 30));
    assert_eq!(
        before["watermark"],
        json!(ReadWatermark::new(Epoch::FIRST, TabletSeq::FIRST))
    );
    pool.advance_committed_seq(TABLET, Epoch::FIRST, seq)
        .unwrap();
    let after = read(&source, &auth, &pool, 8, 42);
    assert_eq!(after["segments"], expected(16, 32));
    assert_eq!(
        after["watermark"],
        json!(ReadWatermark::new(Epoch::FIRST, seq))
    );
    let parts = pool.sim_step_checkpoint_l0().unwrap();
    assert!(!parts.is_empty());
    for part in parts {
        pool.sim_step_compact_l0_to_l1(part.part_id).unwrap();
    }
    drop(pool);
    let pool = open(root.path()).unwrap();
    let source = replay(&services, &pods);
    assert_eq!(read(&source, &auth, &pool, 8, 42), after);
    assert_eq!(
        read(&source, &auth, &pool, 30, 32)["segments"],
        json!([candidates(
            30,
            32,
            "svc-b",
            &[node(
                "node-b",
                &[json!({"pod_uid":"pod-b", "evidence":"no_committed_sample"})]
            )]
        )])
    );

    // A stale targetRef cannot borrow the live Pod by name and address.
    let mut stale = services;
    stale[1]["endpoint_slices"]["list"]["items"][0]["endpoints"][0]["targetRef"]["uid"] =
        json!("pod-a");
    assert_eq!(
        read(&replay(&stale, &pods), &auth, &pool, 30, 33)["segments"],
        json!([unknown(30, 33)])
    );
    // Even a generation with only stale points needs its exact node grant.
    auth.generations
        .insert("svc-b", BTreeSet::from([("pod-b", "node-a")]));
    assert_eq!(
        source.read(CALLER, &auth, &pool, 8, 32, MAX),
        Err(ContextError::Forbidden)
    );
}

#[test]
fn staggered_losses_need_independent_relists_and_fresh_binding_evidence() {
    let (_root, pool, id) = setup();
    let auth = access();
    for lost in ["services", "endpoint_slices"] {
        let (mut services, mut pods) = initial_lists();
        let mut interrupted = batch(16, &[]);
        interrupted[lost]["continuous"] = json!(false);
        services["watch"] = json!([batch(14, &[]), interrupted, batch(17, &[])]);
        let mut relist = services.clone();
        relist["requested_ms"] = json!(18);
        relist["observed_ms"] = json!(19);
        relist["watch"] = json!([batch(40, &[])]);
        let services = [services, relist];

        // A BOOKMARK without progress cannot extend coverage. A later
        // healthy-looking cut on that same connection cannot restart it.
        let mut stopped = pods["watch"][1].clone();
        stopped["through_ms"] = Value::Null;
        stopped["observed_ms"] = json!(24);
        pods["watch"] = json!([cut(22, 23), stopped, cut(26, 27)]);
        let mut relist = pods.clone();
        relist["requested_ms"] = json!(28);
        relist["observed_ms"] = json!(29);
        relist["watch"] = json!([cut(38, 39)]);
        let mut pods = [pods, relist];
        let source = replay(&services, &pods);
        let interval = |start, end, at| {
            candidates(
                start,
                end,
                "svc-a",
                &[node("node-a", &[witnessed("pod-a", id, at)])],
            )
        };
        assert_eq!(
            read(&source, &auth, &pool, 8, 42)["segments"],
            json!([
                unknown(8, 10),
                interval(10, 14, 10),
                unknown(14, 19),
                interval(19, 22, 19),
                unknown(22, 29),
                interval(29, 38, 30),
                unknown(38, 42)
            ]),
            "{lost}"
        );
        pods[1]["confirmed_bindings"] = json!([]);
        assert_eq!(
            read(&replay(&services, &pods), &auth, &pool, 19, 42)["segments"],
            json!([interval(19, 22, 19), unknown(22, 42)])
        );
    }
}

#[test]
fn transient_slice_and_ip_changes_leave_holes_but_empty_inventory_needs_no_pod() {
    let (mut services, mut pods) = initial_lists();
    let slice = &services["endpoint_slices"]["list"]["items"][0];
    let removed = change(slice, "temporary", &[]);
    let restored = change(slice, "restored", slice["endpoints"].as_array().unwrap());
    let emptied = change(slice, "empty", &[]);
    services["watch"] = json!([
        batch(12, &[]),
        batch(14, &[removed, restored]),
        batch(19, &[]),
        batch(20, &[emptied]),
        batch(40, &[])
    ]);
    // A short-lived third party on the same IP never becomes a candidate,
    // yet its appearance invalidates the entire preceding interval.
    let mut other = pods["lists"][0]["items"][0].clone();
    other["apiVersion"] = json!("v1");
    other["kind"] = json!("Pod");
    other["metadata"]["name"] = json!("temporary");
    other["metadata"]["uid"] = json!("other");
    let mut transient = cut(16, 17);
    transient["events"] = json!([
        {"type":"ADDED", "object":other}, {"type":"DELETED", "object":other}
    ]);
    pods["watch"] = json!([cut(15, 15), transient, cut(18, 19)]);
    let source = replay(&[services], &[pods]);
    let (_root, mut pool, id) = setup();
    commit(
        &mut pool,
        vec![],
        &[(id, 12, 1.0), (id, 15, 2.0), (id, 17, 3.0), (id, 18, 4.0)],
    );
    let mut auth = access();
    let placed = |start, end, pod| candidates(start, end, "svc-a", &[node("node-a", &[pod])]);
    let missing = json!({"pod_uid":"pod-a", "evidence":"no_committed_sample"});
    assert_eq!(
        read(&source, &auth, &pool, 8, 42)["segments"],
        json!([
            unknown(8, 10),
            placed(10, 12, witnessed("pod-a", id, 10)),
            unknown(12, 14),
            placed(14, 15, missing),
            unknown(15, 17),
            placed(17, 18, witnessed("pod-a", id, 17)),
            unknown(18, 20),
            empty(20, 40, "svc-a"),
            unknown(40, 42)
        ])
    );
    // Samples exist at every millisecond in this clipped request.
    assert_eq!(
        read(&source, &auth, &pool, 18, 21)["segments"],
        json!([unknown(18, 20), empty(20, 21, "svc-a")])
    );
    auth.metric = "absent";
    let unmatched = json!({"pod_uid":"pod-a", "evidence":"no_matching_series"});
    assert_eq!(
        read(&source, &auth, &pool, 17, 18)["segments"],
        json!([placed(17, 18, unmatched)])
    );
    auth.generations.remove("svc-a");
    assert_eq!(
        source.read(CALLER, &auth, &pool, 20, 21, MAX),
        Err(ContextError::Forbidden)
    );
}

#[test]
fn host_identity_clock_and_combined_import_limits_are_checked_before_returning_a_capture() {
    let services = export(SERVICE_WATCH);
    let pods = export(POD_WATCH);
    let mut foreign = pods;
    foreign.source.owner.scope = ScopeId(3);
    let mut other = pods;
    other.source.issuer = "other";
    for mismatched in [
        foreign,
        other,
        Export {
            sample_clock: "other",
            ..pods
        },
    ] {
        assert!(matches!(
            Capture::import_watch(services, mismatched, Limits::MAX),
            Err(ContextError::Forbidden)
        ));
    }
    let mut blank = [services, pods];
    for input in &mut blank {
        input.sample_clock = " ";
    }
    assert!(matches!(
        Capture::import_watch(blank[0], blank[1], Limits::MAX),
        Err(ContextError::InvalidInput)
    ));
    let (mut bad_service, mut bad_pods) = captures();
    bad_service[1]["endpoint_slices"]["issuer"] = json!("wrong");
    bad_pods[0]["watch"][2]["confirmed_bindings"][0]["metadata"]["namespace"] = json!("other");
    let bad_service = serde_json::to_vec(&bad_service).unwrap();
    let bad_pods = serde_json::to_vec(&bad_pods).unwrap();
    for (left, right) in [(export(&bad_service), pods), (services, export(&bad_pods))] {
        assert!(matches!(
            Capture::import_watch(left, right, Limits::MAX),
            Err(ContextError::Forbidden)
        ));
    }
    let exact = Limits {
        max_input_bytes: SERVICE_WATCH.len() + POD_WATCH.len(),
        ..Limits::MAX
    };
    assert!(Capture::import_watch(services, pods, exact).is_ok());
    for low in [
        Limits {
            max_input_bytes: exact.max_input_bytes - 1,
            ..exact
        },
        Limits {
            max_history_bytes: 0,
            ..exact
        },
    ] {
        assert!(matches!(
            Capture::import_watch(services, pods, low),
            Err(ContextError::Budget(Limit::InputBytes))
        ));
    }
    assert!(matches!(
        Capture::import_watch(
            services,
            pods,
            Limits {
                timeout: Duration::ZERO,
                ..exact
            }
        ),
        Err(ContextError::Budget(Limit::Timeout))
    ));
}
