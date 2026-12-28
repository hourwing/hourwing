// SPDX-License-Identifier: Apache-2.0
//! Exercise the opt-in example against real committed, checkpointed and
//! reopened local tablets. No Kubernetes connection or external service.

#![forbid(unsafe_code)]

#[path = "kube_service_placement/by_node.rs"]
mod by_node;
#[path = "../examples/kube_service_placement/main.rs"]
pub mod demo;
#[path = "kube_service_placement/watch.rs"]
mod watch;
#[path = "kube_service_placement/watch_example.rs"]
mod watch_example;

use demo::placement::{Budget, Capture, Grant, Principal};
use demo::{fixture, grant, open, submit, Pool, CALLER, OWNER, PODS, SERVICES, TABLET};
use hourwing_cluster::entity_context::{ContextError, Limit};
use hourwing_tablet_contract::series::entity::EntityScope;
use hourwing_tablet_contract::{
    CanonicalLabel, Epoch, OriginSeq, ReadWatermark, ScopeId, SeriesDef, SeriesId, SimStepEngine,
    SlotId, TabletId, TabletSeq, TabletStorageEngine, TimeRange,
};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

const MAX: Budget = Budget::MAX;

fn setup() -> (tempfile::TempDir, Pool, SeriesId) {
    let root = tempfile::tempdir().unwrap();
    let mut pool = open(root.path()).unwrap();
    let id = fixture(&mut pool).unwrap();
    (root, pool, id)
}

fn define(pool: &mut Pool, scope: ScopeId, extra: &[(&str, &str)]) -> SeriesDef {
    let mut labels = BTreeMap::from([
        ("__name__", "http_requests_total"),
        ("cluster", "east"),
        ("namespace", "prod"),
        ("pod", "checkout-pod"),
        ("instance", "192.0.2.8:8080"),
        ("private", "never-export"),
    ]);
    labels.extend(extra.iter().copied());
    let labels = labels
        .into_iter()
        .map(|(k, v)| CanonicalLabel::new(k, v).unwrap())
        .collect();
    let (def, fresh) = pool
        .allocate_series(TABLET, scope, SlotId(1), labels, OriginSeq::ZERO)
        .unwrap();
    assert!(fresh);
    def
}

fn commit(pool: &mut Pool, defs: Vec<SeriesDef>, rows: &[(SeriesId, i64, f64)]) {
    let seq = submit(pool, defs, rows).unwrap();
    pool.advance_committed_seq(TABLET, Epoch::FIRST, seq)
        .unwrap();
}

fn read(source: &Capture<'_>, auth: &Grant<'_>, pool: &Pool, from: i64, until: i64) -> Value {
    let bytes = source.read(CALLER, auth, pool, from, until, MAX).unwrap();
    assert_eq!(bytes.last(), Some(&b'\n'));
    serde_json::from_slice(&bytes).unwrap()
}

fn witnessed(pod: &str, id: SeriesId, at: i64) -> Value {
    json!({"pod_uid":pod, "evidence":"witnessed", "series_id":id, "timestamp_ms":at})
}

fn node(uid: &str, pods: &[Value]) -> Value {
    json!({"node_uid":uid,"pods":pods})
}

fn candidates(start: i64, end: i64, service: &str, nodes: &[Value]) -> Value {
    json!({
        "from_ms":start, "until_ms":end, "status":"candidates", "service_uid":service,
        "inferred_via":"endpoint_slice", "placement_via":"confirmed_binding", "nodes":nodes
    })
}

fn unknown(start: i64, end: i64) -> Value {
    json!({"from_ms":start, "until_ms":end, "status":"unknown"})
}

fn recreated() -> (Capture<'static>, Grant<'static>) {
    let mut frames: Vec<Value> = serde_json::from_slice(SERVICES).unwrap();
    frames[1]["services"][0]["metadata"]["uid"] = json!("service-2");
    let meta = &mut frames[1]["endpoint_slices"][0]["metadata"];
    meta["uid"] = json!("slice-new");
    meta["ownerReferences"][0]["uid"] = json!("service-2");
    let source = Capture::import(OWNER, &serde_json::to_vec(&frames).unwrap(), PODS).unwrap();
    let mut auth = grant().unwrap();
    auth.generations = BTreeMap::from([
        ("service-1", BTreeSet::from([("pod-a", "node-a")])),
        ("service-2", BTreeSet::from([("pod-b", "node-b")])),
    ]);
    (source, auth)
}

#[test]
fn generations_reusing_names_ip_and_series_follow_the_same_committed_cut_through_reopen() {
    let (source, auth) = recreated();
    let (root, mut pool, id) = setup();
    let stale = f64::from_bits(hourwing_promql::STALE_NAN);
    let seq = submit(
        &mut pool,
        vec![],
        &[
            (id, 10, stale),
            (id, 20, 0.0),
            (id, 29, 0.0),
            (id, 30, stale),
            (id, 32, 0.0),
        ],
    )
    .unwrap();
    let expected = |seq, first, second| {
        json!({
            "scope": OWNER.scope, "cluster":"east", "namespace":"prod", "tablet":TABLET,
            "watermark": ReadWatermark::new(Epoch::FIRST, seq),
            "service":"checkout","tcp_vip":"10.96.0.42:80","metric":"http_requests_total",
            "segments":[
                unknown(8,10),
                candidates(10,20,"service-1",&[node("node-a",&[witnessed("pod-a",id,first)])]),
                unknown(20,30),
                candidates(30,40,"service-2",&[node("node-b",&[witnessed("pod-b",id,second)])]),
                unknown(40,42)
            ]
        })
    };
    assert_eq!(
        read(&source, &auth, &pool, 8, 42),
        expected(TabletSeq::FIRST, 10, 30)
    );
    pool.advance_committed_seq(TABLET, Epoch::FIRST, seq)
        .unwrap();
    let committed = expected(seq, 19, 32);
    assert_eq!(read(&source, &auth, &pool, 8, 42), committed);
    assert_eq!(
        read(&source, &auth, &pool, 20, 30)["segments"],
        json!([unknown(20, 30)])
    );
    assert_eq!(
        read(&source, &auth, &pool, 30, 32)["segments"][0]["nodes"],
        json!([node(
            "node-b",
            &[json!({"pod_uid":"pod-b","evidence":"no_committed_sample"})]
        )])
    );
    // A stale LWW winner uses a point even though it cannot witness a path.
    assert_eq!(
        source.read(
            CALLER,
            &auth,
            &pool,
            30,
            32,
            Budget {
                max_points: 0,
                ..MAX
            }
        ),
        Err(ContextError::Budget(Limit::Samples))
    );
    let parts = pool.sim_step_checkpoint_l0().unwrap();
    assert!(!parts.is_empty());
    assert_eq!(read(&source, &auth, &pool, 8, 42), committed);
    for part in parts {
        pool.sim_step_compact_l0_to_l1(part.part_id).unwrap();
    }
    drop(pool);
    assert_eq!(
        read(&source, &auth, &open(root.path()).unwrap(), 8, 42),
        committed
    );
}

#[test]
fn adjacent_service_uids_split_one_continuous_pod_and_do_not_borrow_a_witness() {
    let frames: Vec<Value> = serde_json::from_slice(SERVICES).unwrap();
    let mut left = frames[0].clone();
    let mut right = left.clone();
    left["until_ms"] = json!(15);
    right["from_ms"] = json!(15);
    right["services"][0]["metadata"]["uid"] = json!("service-2");
    let meta = &mut right["endpoint_slices"][0]["metadata"];
    meta["uid"] = json!("slice-2");
    meta["ownerReferences"][0]["uid"] = json!("service-2");
    let frames = serde_json::to_vec(&[left, right]).unwrap();
    let source = Capture::import(OWNER, &frames, PODS).unwrap();
    let (_root, mut pool, id) = setup();
    let mut auth = grant().unwrap();
    assert_eq!(
        source.read(CALLER, &auth, &pool, 14, 16, MAX),
        Err(ContextError::Forbidden)
    );
    auth.generations
        .insert("service-2", BTreeSet::from([("pod-a", "node-a")]));
    // The definition contains only the new UID, and is visible for both
    // halves of the read. Its point on the boundary belongs only to the right.
    let new = define(&mut pool, OWNER.scope, &[("service_uid", "service-2")]);
    let new_id = new.series_id;
    commit(&mut pool, vec![new], &[(new_id, 15, 0.0)]);
    let missing = json!({"pod_uid":"pod-a","evidence":"no_committed_sample"});
    assert_eq!(
        read(&source, &auth, &pool, 14, 16)["segments"],
        json!([
            candidates(14, 15, "service-1", &[node("node-a", &[missing])]),
            candidates(
                15,
                16,
                "service-2",
                &[node("node-a", &[witnessed("pod-a", new_id, 15)])]
            )
        ])
    );
    assert_eq!(
        read(&source, &auth, &pool, 10, 15)["segments"][0]["nodes"][0]["pods"][0],
        witnessed("pod-a", id, 10)
    );
}

// A and C share a binding target. D runs on a different Node. All three
// placements span [10,20) across four EndpointSlice inventories.
fn rollout() -> (Capture<'static>, Grant<'static>) {
    let mut shots: Vec<Value> = serde_json::from_slice(PODS).unwrap();
    shots.truncate(2);
    for shot in &mut shots {
        let mut second_node = shot["objects"][3].clone();
        second_node["metadata"]["uid"] = json!("node-d");
        second_node["metadata"]["name"] = json!("worker-d");
        shot["objects"].as_array_mut().unwrap().push(second_node);
        for (name, uid, ip, worker, target) in [
            ("peer", "pod-c", "192.0.2.9", "worker", "node-a"),
            ("next", "pod-d", "192.0.2.10", "worker-d", "node-d"),
        ] {
            let mut pod = shot["objects"][0].clone();
            pod["metadata"]["name"] = json!(name);
            pod["metadata"]["uid"] = json!(uid);
            pod["spec"]["nodeName"] = json!(worker);
            pod["status"]["podIP"] = json!(ip);
            shot["objects"].as_array_mut().unwrap().push(pod);
            let mut binding = shot["confirmed_bindings"][0].clone();
            binding["metadata"]["name"] = json!(name);
            binding["metadata"]["uid"] = json!(uid);
            binding["target"]["name"] = json!(worker);
            binding["target"]["uid"] = json!(target);
            shot["confirmed_bindings"]
                .as_array_mut()
                .unwrap()
                .push(binding);
        }
    }
    let frames: Vec<Value> = serde_json::from_slice(SERVICES).unwrap();
    let endpoint = |name, uid, ip| {
        json!({
            "addresses":[ip], "targetRef":{"kind":"Pod","namespace":"prod","name":name,"uid":uid}
        })
    };
    let a = endpoint("checkout-pod", "pod-a", "192.0.2.8");
    let c = endpoint("peer", "pod-c", "192.0.2.9");
    let d = endpoint("next", "pod-d", "192.0.2.10");
    let frame = |from, until, members: &[Value]| {
        let mut frame = frames[0].clone();
        frame["from_ms"] = json!(from);
        frame["until_ms"] = json!(until);
        frame["endpoint_slices"][0]["metadata"]["resourceVersion"] = json!(format!("rv-{from}"));
        frame["endpoint_slices"][0]["endpoints"] = json!(members);
        frame
    };
    let inventory = [
        frame(16, 20, std::slice::from_ref(&d)),
        frame(10, 12, std::slice::from_ref(&a)),
        frame(12, 14, &[c.clone(), a]),
        frame(14, 16, &[d, c]),
    ];
    let source = Capture::import(
        OWNER,
        &serde_json::to_vec(&inventory).unwrap(),
        &serde_json::to_vec(&shots).unwrap(),
    )
    .unwrap();
    let mut auth = grant().unwrap();
    auth.generations
        .get_mut("service-1")
        .unwrap()
        .extend([("pod-c", "node-a"), ("pod-d", "node-d")]);
    (source, auth)
}

#[test]
fn colocated_pods_then_cross_node_overlap_then_handoff_are_not_a_union() {
    let (source, auth) = rollout();
    let (_root, mut pool, a) = setup();
    let peer = define(
        &mut pool,
        OWNER.scope,
        &[("pod", "peer"), ("instance", "192.0.2.9:8080")],
    );
    let next = define(
        &mut pool,
        OWNER.scope,
        &[("pod", "next"), ("instance", "192.0.2.10:8080")],
    );
    let (c, d) = (peer.series_id, next.series_id);
    commit(
        &mut pool,
        vec![peer, next],
        &[
            (a, 12, 1.0),
            (a, 14, 2.0),
            (c, 11, 3.0),
            (c, 13, 4.0),
            (c, 14, 5.0),
            (c, 16, 6.0),
            (d, 13, 7.0),
            (d, 15, 8.0),
            (d, 16, 0.0),
        ],
    );
    // Exactly one point per path qualifies. A@14, A@19, C@11, C@16
    // and D@13 must not be visited despite valid placements.
    let exact = Budget {
        max_paths: 6,
        max_series: 6,
        max_points: 6,
        max_fanout: 2,
        ..MAX
    };
    let query = |budget| source.read(CALLER, &auth, &pool, 10, 20, budget);
    let bytes = query(exact).unwrap();
    let report: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        report["segments"],
        json!([
            candidates(
                10,
                12,
                "service-1",
                &[node("node-a", &[witnessed("pod-a", a, 10)])]
            ),
            candidates(
                12,
                14,
                "service-1",
                &[node(
                    "node-a",
                    &[witnessed("pod-a", a, 12), witnessed("pod-c", c, 13)]
                )]
            ),
            candidates(
                14,
                16,
                "service-1",
                &[
                    node("node-a", &[witnessed("pod-c", c, 14)]),
                    node("node-d", &[witnessed("pod-d", d, 15)])
                ]
            ),
            candidates(
                16,
                20,
                "service-1",
                &[node("node-d", &[witnessed("pod-d", d, 16)])]
            )
        ])
    );
    // Clipping to one millisecond retains the peer but loses its later witness.
    assert_eq!(
        read(&source, &auth, &pool, 12, 13)["segments"],
        json!([candidates(
            12,
            13,
            "service-1",
            &[node(
                "node-a",
                &[
                    witnessed("pod-a", a, 12),
                    json!({"pod_uid":"pod-c","evidence":"no_committed_sample"})
                ]
            )]
        )])
    );
    assert_eq!(
        query(Budget {
            max_output_bytes: bytes.len(),
            ..exact
        })
        .unwrap(),
        bytes
    );
    for low in [
        Budget {
            max_fanout: 1,
            ..exact
        },
        Budget {
            max_paths: 5,
            ..exact
        },
        Budget {
            max_series: 5,
            ..exact
        },
        Budget {
            max_points: 5,
            ..exact
        },
        Budget {
            max_query_bytes: 1,
            ..exact
        },
        Budget {
            max_output_bytes: bytes.len() - 1,
            ..exact
        },
        Budget {
            timeout: Duration::ZERO,
            ..exact
        },
    ] {
        assert!(matches!(query(low), Err(ContextError::Budget(_))));
    }
    let mut swapped = auth;
    swapped.generations.insert(
        "service-1",
        BTreeSet::from([
            ("pod-a", "node-a"),
            ("pod-c", "node-d"),
            ("pod-d", "node-a"),
        ]),
    );
    assert_eq!(
        source.read(CALLER, &swapped, &pool, 10, 20, MAX),
        Err(ContextError::Forbidden)
    );
}

#[test]
fn witnessed_empty_watch_loss_unproven_binding_and_no_series_stay_distinct() {
    let mut frames: Vec<Value> = serde_json::from_slice(SERVICES).unwrap();
    let mut active = frames.remove(0);
    let mut empty = active.clone();
    empty["until_ms"] = json!(12);
    empty["endpoint_slices"][0]["metadata"]["resourceVersion"] = json!("empty");
    empty["endpoint_slices"][0]["endpoints"] = json!([]);
    active["from_ms"] = json!(14);
    let frames = serde_json::to_vec(&[empty, active]).unwrap();
    let source = Capture::import(OWNER, &frames, PODS).unwrap();
    let mut auth = grant().unwrap();
    auth.metric = "no_such_series";
    let (_root, mut pool, _) = setup();
    let empty = json!({
        "from_ms":9, "until_ms":12, "status":"known_empty",
        "service_uid":"service-1", "inferred_via":"endpoint_slice"
    });
    let missing = json!({"pod_uid":"pod-a","evidence":"no_matching_series"});
    assert_eq!(
        read(&source, &auth, &pool, 9, 22)["segments"],
        json!([
            empty,
            unknown(12, 14),
            candidates(14, 20, "service-1", &[node("node-a", &[missing])]),
            unknown(20, 22)
        ])
    );
    // Without a matching UID binding on the second read, even a real
    // committed point (19) cannot fill the placement hole.
    let mut shots: Vec<Value> = serde_json::from_slice(PODS).unwrap();
    shots[1]["objects"] = json!([]);
    shots[1]["confirmed_bindings"] = json!([]);
    let incomplete = Capture::import(OWNER, &frames, &serde_json::to_vec(&shots).unwrap()).unwrap();
    assert_eq!(
        read(&incomplete, &grant().unwrap(), &pool, 14, 20)["segments"],
        json!([unknown(14, 20)])
    );
    auth.generations.get_mut("service-1").unwrap().clear();
    let no_pins = Budget {
        max_paths: 0,
        max_points: 0,
        ..MAX
    };
    let bytes = source.read(CALLER, &auth, &pool, 9, 14, no_pins).unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes).unwrap()["segments"],
        json!([empty, unknown(12, 14)])
    );
    assert_eq!(
        source.read(CALLER, &auth, &pool, 9, 22, MAX),
        Err(ContextError::Forbidden)
    );
    pool.fence_tablet(TABLET, Epoch(2)).unwrap();
    assert_eq!(
        source.read(CALLER, &auth, &pool, 9, 14, no_pins),
        Err(ContextError::Unavailable)
    );
}

#[test]
fn current_principal_issuer_and_every_generation_are_checked_before_storage() {
    let (source, mut auth) = recreated();
    let (_root, pool, _) = setup();
    auth.tablet = TabletId(99);
    let denied =
        |caller, grant: &Grant<'_>| source.read(caller, grant, &pool, 8, 42, MAX).unwrap_err();
    assert_eq!(denied(CALLER, &auth), ContextError::Unavailable);
    assert_eq!(
        denied(
            Principal {
                subject: "other",
                ..CALLER
            },
            &auth
        ),
        ContextError::Forbidden
    );
    for owner in [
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
        auth.principal.owner = owner;
        assert_eq!(denied(auth.principal, &auth), ContextError::Forbidden);
        assert!(matches!(
            Capture::import(owner, SERVICES, PODS),
            Err(ContextError::Forbidden)
        ));
    }
    auth.principal = CALLER;
    auth.window = TimeRange::half_open(8, 41).unwrap();
    assert_eq!(denied(CALLER, &auth), ContextError::Forbidden);
    auth.window = TimeRange::inclusive(i64::MIN, i64::MAX).unwrap();
    assert_eq!(
        source.read(CALLER, &auth, &pool, i64::MIN, i64::MAX, MAX),
        Err(ContextError::Budget(Limit::Window))
    );
    assert_eq!(
        source.read(CALLER, &auth, &pool, 10, 10, MAX),
        Err(ContextError::InvalidInput)
    );
    for metric in ["", "1invalid", "rate(x[5m])", ".*"] {
        auth.metric = metric;
        assert_eq!(denied(CALLER, &auth), ContextError::InvalidInput);
    }
    auth.metric = grant().unwrap().metric;
    auth.service = "other";
    assert_eq!(denied(CALLER, &auth), ContextError::Forbidden);
    auth.service = "checkout";
    for pair in [("pod-a", "node-b"), ("pod-b", "node-a")] {
        auth.generations.insert("service-2", BTreeSet::from([pair]));
        assert_eq!(denied(CALLER, &auth), ContextError::Forbidden);
    }
    auth.generations.remove("service-2");
    assert_eq!(denied(CALLER, &auth), ContextError::Forbidden);
    let mut shots: Vec<Value> = serde_json::from_slice(PODS).unwrap();
    shots[0]["cluster"] = json!("west");
    assert!(matches!(
        Capture::import(OWNER, SERVICES, &serde_json::to_vec(&shots).unwrap()),
        Err(ContextError::Forbidden)
    ));
}

#[test]
fn shared_tablet_does_not_witness_foreign_series_or_return_private_labels() {
    let source = Capture::import(OWNER, SERVICES, PODS).unwrap();
    let auth = grant().unwrap();
    let (_root, mut pool, _) = setup();
    let mut defs: Vec<_> = [
        ("cluster", "west"),
        ("namespace", "dev"),
        ("__name__", "other"),
        ("pod", "peer"),
        ("pod_uid", "pod-b"),
        ("uid", "pod-b"),
        ("instance", "10.96.0.42:80"),
    ]
    .into_iter()
    .map(|pair| define(&mut pool, OWNER.scope, &[pair]))
    .collect();
    let valid = define(
        &mut pool,
        OWNER.scope,
        &[
            ("service_uid", "service-1"),
            ("k8s_pod_uid", "pod-a"),
            ("node_uid", "node-a"),
            ("replicaset_uid", "rs-a"),
            ("deployment_uid", "deployment-a"),
        ],
    );
    let id = valid.series_id;
    defs.push(valid);
    let rows: Vec<_> = defs.iter().map(|def| (def.series_id, 12, 1.0)).collect();
    commit(&mut pool, defs, &rows);
    let foreign = define(&mut pool, ScopeId(3), &[]);
    let other = foreign.series_id;
    commit(&mut pool, vec![foreign], &[(other, 12, 2.0)]);
    let bytes = source
        .read(
            CALLER,
            &auth,
            &pool,
            12,
            13,
            Budget {
                max_points: 1,
                ..MAX
            },
        )
        .unwrap();
    let report: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        report["segments"],
        json!([candidates(
            12,
            13,
            "service-1",
            &[node("node-a", &[witnessed("pod-a", id, 12)])]
        )])
    );
    let text = std::str::from_utf8(&bytes).unwrap();
    for secret in [
        "never-export",
        "private",
        "checkout-reader",
        "192.0.2.8",
        "deployment-a",
    ] {
        assert!(!text.contains(secret));
    }
}

#[test]
fn a_contradictory_witness_fails_the_entire_request_including_an_authorized_prefix() {
    let source = Capture::import(OWNER, SERVICES, PODS).unwrap();
    let auth = grant().unwrap();
    let (_root, mut pool, id) = setup();
    let mut defs = Vec::new();
    let mut rows = Vec::new();
    for (ms, pair) in (31..).zip([
        ("service_uid", "service-2"),
        ("k8s_service_uid", "service-2"),
        ("k8s_pod_uid", "pod-a"),
        ("k8s_node_uid", "node-a"),
        ("node_uid", "node-a"),
        ("replicaset_uid", "rs-a"),
        ("deployment_uid", "deployment-a"),
        ("k8s_namespace_name", "dev"),
    ]) {
        let def = define(&mut pool, OWNER.scope, &[pair]);
        rows.push((def.series_id, ms, 0.0));
        defs.push(def);
    }
    commit(&mut pool, defs, &rows);
    for &(_, ms, _) in &rows {
        assert_eq!(
            source.read(CALLER, &auth, &pool, ms, ms + 1, MAX),
            Err(ContextError::Forbidden)
        );
    }
    // A valid earlier witness cannot mask a later contradiction. The
    // same conflicting directory entries are harmless outside their rows.
    assert_eq!(
        source.read(CALLER, &auth, &pool, 8, 42, MAX),
        Err(ContextError::Forbidden)
    );
    assert_eq!(
        read(&source, &auth, &pool, 30, 31)["segments"][0]["nodes"][0]["pods"][0],
        witnessed("pod-b", id, 30)
    );
    // Now 31 is itself the first live point after an authorized prefix.
    commit(
        &mut pool,
        vec![],
        &[(id, 30, f64::from_bits(hourwing_promql::STALE_NAN))],
    );
    assert_eq!(
        source.read(CALLER, &auth, &pool, 8, 42, MAX),
        Err(ContextError::Forbidden)
    );
}

#[test]
fn cli_requires_explicit_enable_and_has_no_output_on_failure() {
    for args in [vec![], vec!["8", "42"], vec!["--enable", "7", "42"]] {
        let mut out = Vec::new();
        let args: Vec<_> = args.into_iter().map(String::from).collect();
        assert!(demo::run(&args, &mut out).is_err());
        assert!(out.is_empty());
    }
    let mut out = Vec::new();
    demo::run(&["--enable".into(), "19".into(), "31".into()], &mut out).unwrap();
    let report: Value = serde_json::from_slice(&out).unwrap();
    let segments = report["segments"].as_array().unwrap();
    assert_eq!(segments.len(), 3);
    assert_eq!(segments[0]["nodes"][0]["node_uid"], "node-a");
    assert_eq!(segments[0]["nodes"][0]["pods"][0]["timestamp_ms"], 19);
    assert_eq!(segments[1], unknown(20, 30));
    assert_eq!(segments[2]["nodes"][0]["node_uid"], "node-b");
    assert_eq!(segments[2]["nodes"][0]["pods"][0]["timestamp_ms"], 30);
}
