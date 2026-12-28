// SPDX-License-Identifier: Apache-2.0
//! Exercise --pod-owners across IP/socket reuse, gaps, boundaries, wrong
//! tenants, uncertified nodes, untrusted instances and budgets.

use super::*;
use hourwing_tablet_contract::entity_events::PodQuery;
use import::{import_history, MAX_INPUT_BYTES};
use owners::{report, Error as OwnersError, Query};

const POD_IP: &str = "192.0.2.8";

fn parse_query(args: &[&str]) -> Result<Query, OwnersError> {
    let owned: Vec<String> = args.iter().map(ToString::to_string).collect();
    Query::parse(&owned)
}

fn run_owners(
    owner: EntityScope<'_>,
    args: &[&str],
    input: &[u8],
    budget: usize,
) -> Result<Value, OwnersError> {
    let query = parse_query(args)?;
    let bytes = report(owner, query, input, budget)?;
    assert_eq!(bytes.last(), Some(&b'\n'));
    Ok(serde_json::from_slice(&bytes).unwrap())
}

fn run_shots(owner: EntityScope<'_>, args: &[&str], shots: &[Value]) -> Result<Value, OwnersError> {
    let bytes = serde_json::to_vec(shots).unwrap();
    run_owners(owner, args, &bytes, BUDGET)
}

fn assert_no_object_details(text: &str) {
    for secret in [
        "pod-a",
        "pod-b",
        "node-a",
        "node-b",
        "rs-a",
        "rs-b",
        "deployment-a",
        "deployment-b",
        "checkout-pod",
        POD_IP,
    ] {
        assert!(
            !text.contains(secret),
            "unexpected detail `{secret}` leaked in `{text}`"
        );
    }
}

#[test]
fn ip_and_socket_reuse_across_gap_agree_with_real_interval_index() {
    let mut shots = snapshots();
    shots.swap(0, 4);
    let mut replay = shots[1].clone();
    replay["objects"].as_array_mut().unwrap().reverse();
    shots.push(replay);
    let data = serde_json::to_vec(&shots).unwrap();

    let expected_segments = json!([
        {"from_ms": 8, "until_ms": 10, "status": "unknown"},
        {
            "from_ms": 10, "until_ms": 20, "status": "known",
            "placement_via": "confirmed_binding",
            "pod_uid": "pod-a", "pod": "checkout-pod", "instance": ENDPOINT,
            "node_uid": "node-a", "replica_set_uid": "rs-a", "deployment_uid": "deployment-a",
            "phase": null
        },
        {"from_ms": 20, "until_ms": 30, "status": "unknown"},
        {
            "from_ms": 30, "until_ms": 40, "status": "known",
            "placement_via": "confirmed_binding",
            "pod_uid": "pod-b", "pod": "checkout-pod", "instance": ENDPOINT,
            "node_uid": "node-b", "replica_set_uid": "rs-b", "deployment_uid": "deployment-b",
            "phase": null
        },
        {"from_ms": 40, "until_ms": 42, "status": "unknown"}
    ]);

    for (addr, kind) in [(POD_IP, "pod_ip"), (ENDPOINT, "pod_socket")] {
        let out = run_owners(A, &["direct-pod", addr, "8", "42"], &data, BUDGET).unwrap();
        assert_eq!(
            out,
            json!({
                "scope": 2, "cluster": "east", "namespace": "prod",
                "address": addr, "address_kind": kind, "path_mode": "direct_pod",
                "from_ms": 8, "until_ms": 42,
                "segments": expected_segments
            })
        );
    }

    // Cross-check every millisecond against both real interval indexes.
    let (history, pods) = import_history(A, &data, BUDGET, Some(BUDGET)).unwrap();
    let pods = pods.unwrap();
    let mut directory = ReplicaSeriesDirectory::new(TABLET, SlotRange::new(0, 127).unwrap());
    directory.apply_series_def(series()).unwrap();
    let selection = history
        .select(
            &directory,
            A.scope,
            WM,
            None,
            TimeRange::half_open(8, 42).unwrap(),
            query(Entity::Instance(ENDPOINT)),
        )
        .unwrap();
    let out = run_owners(A, &["direct-pod", POD_IP, "8", "42"], &data, BUDGET).unwrap();
    for segment in out["segments"].as_array().unwrap() {
        let from = segment["from_ms"].as_i64().unwrap();
        let until = segment["until_ms"].as_i64().unwrap();
        for ms in from..until {
            let selected = selection.placement_at(SeriesId(1), ms);
            match segment["status"].as_str().unwrap() {
                "unknown" => {
                    assert!(selected.is_none());
                    for uid in ["pod-a", "pod-b"] {
                        let q = PodQuery {
                            owner: A,
                            pod_uid: uid,
                            max_bytes: BUDGET,
                        };
                        assert!(pods.at(q, ms).unwrap().is_none());
                    }
                }
                "known" => {
                    let path = selected.unwrap();
                    let uid = segment["pod_uid"].as_str().unwrap();
                    assert_eq!(path.pod_uid, uid);
                    assert_eq!(path.node_uid, segment["node_uid"].as_str().unwrap());
                    assert_eq!(
                        path.deployment_uid,
                        segment["deployment_uid"].as_str().unwrap()
                    );
                    let q = PodQuery {
                        owner: A,
                        pod_uid: uid,
                        max_bytes: BUDGET,
                    };
                    assert_eq!(pods.at(q, ms).unwrap().unwrap().placement(), Some(path));
                }
                other => panic!("unexpected status {other}"),
            }
        }
    }

    // Moving the later generation to a new IP must neither hide pod-a's past
    // ownership nor project pod-b's current IP backwards onto [10, 20).
    let mut moved = snapshots();
    for shot in &mut moved[3..] {
        shot["objects"][0]["status"]["podIP"] = json!("192.0.2.9");
    }
    let old_ip = run_shots(A, &["direct-pod", POD_IP, "8", "42"], &moved).unwrap();
    assert_eq!(
        old_ip["segments"],
        json!([
            {"from_ms": 8, "until_ms": 10, "status": "unknown"},
            {
                "from_ms": 10, "until_ms": 20, "status": "known",
                "placement_via": "confirmed_binding",
                "pod_uid": "pod-a", "pod": "checkout-pod", "instance": ENDPOINT,
                "node_uid": "node-a", "replica_set_uid": "rs-a", "deployment_uid": "deployment-a",
                "phase": null
            },
            {"from_ms": 20, "until_ms": 42, "status": "unknown"}
        ])
    );
    let new_ip = run_shots(A, &["direct-pod", "192.0.2.9", "8", "42"], &moved).unwrap();
    assert_eq!(
        new_ip["segments"],
        json!([
            {"from_ms": 8, "until_ms": 30, "status": "unknown"},
            {
                "from_ms": 30, "until_ms": 40, "status": "known",
                "placement_via": "confirmed_binding",
                "pod_uid": "pod-b", "pod": "checkout-pod", "instance": "192.0.2.9:8080",
                "node_uid": "node-b", "replica_set_uid": "rs-b", "deployment_uid": "deployment-b",
                "phase": null
            },
            {"from_ms": 40, "until_ms": 42, "status": "unknown"}
        ])
    );
}

#[test]
fn ip_reuse_across_ports_ipv6_and_simultaneous_ip_collision() {
    // Sequential IP reuse with a different metrics port: bare IP sees both
    // generations; exact socket queries isolate each port.
    let mut port_reuse = snapshots();
    for shot in &mut port_reuse[3..] {
        shot["objects"][0]["spec"]["containers"][0]["ports"][0]["containerPort"] = json!(9090);
    }
    let by_ip = run_shots(A, &["direct-pod", POD_IP, "8", "42"], &port_reuse).unwrap();
    assert_eq!(by_ip["segments"].as_array().unwrap().len(), 5);
    assert_eq!(by_ip["segments"][1]["pod_uid"], "pod-a");
    assert_eq!(by_ip["segments"][1]["instance"], "192.0.2.8:8080");
    assert_eq!(by_ip["segments"][3]["pod_uid"], "pod-b");
    assert_eq!(by_ip["segments"][3]["instance"], "192.0.2.8:9090");

    let by_8080 = run_shots(A, &["direct-pod", "192.0.2.8:8080", "8", "42"], &port_reuse).unwrap();
    assert_eq!(
        by_8080["segments"],
        json!([
            {"from_ms": 8, "until_ms": 10, "status": "unknown"},
            {
                "from_ms": 10, "until_ms": 20, "status": "known",
                "placement_via": "confirmed_binding",
                "pod_uid": "pod-a", "pod": "checkout-pod", "instance": "192.0.2.8:8080",
                "node_uid": "node-a", "replica_set_uid": "rs-a", "deployment_uid": "deployment-a",
                "phase": null
            },
            {"from_ms": 20, "until_ms": 42, "status": "unknown"}
        ])
    );

    let by_9090 = run_shots(A, &["direct-pod", "192.0.2.8:9090", "8", "42"], &port_reuse).unwrap();
    assert_eq!(
        by_9090["segments"],
        json!([
            {"from_ms": 8, "until_ms": 30, "status": "unknown"},
            {
                "from_ms": 30, "until_ms": 40, "status": "known",
                "placement_via": "confirmed_binding",
                "pod_uid": "pod-b", "pod": "checkout-pod", "instance": "192.0.2.8:9090",
                "node_uid": "node-b", "replica_set_uid": "rs-b", "deployment_uid": "deployment-b",
                "phase": null
            },
            {"from_ms": 40, "until_ms": 42, "status": "unknown"}
        ])
    );

    // IPv6 direct Pod IP and bracketed socket.
    let mut ipv6 = snapshots();
    for idx in [0, 1, 3, 4] {
        ipv6[idx]["objects"][0]["status"]["podIP"] = json!("2001:db8::8");
    }
    let v6_ip = run_shots(A, &["direct-pod", "2001:db8::8", "8", "42"], &ipv6).unwrap();
    assert_eq!(v6_ip["address_kind"], "pod_ip");
    assert_eq!(v6_ip["segments"][1]["instance"], "[2001:db8::8]:8080");
    assert_eq!(v6_ip["segments"][3]["pod_uid"], "pod-b");
    let v6_sock = run_shots(A, &["direct-pod", "[2001:db8::8]:8080", "8", "42"], &ipv6).unwrap();
    assert_eq!(v6_sock["address_kind"], "pod_socket");
    assert_eq!(v6_sock["segments"][1]["pod_uid"], "pod-a");
    assert_eq!(v6_sock["segments"][3]["pod_uid"], "pod-b");

    // Two distinct Pods claiming the same podIP concurrently (even on different
    // ports) must fail closed as AmbiguousHistory for both IP and socket queries.
    let mut collision = snapshots();
    collision.truncate(2);
    for shot in &mut collision {
        let mut peer = shot["objects"][0].clone();
        peer["metadata"]["uid"] = json!("pod-c");
        peer["metadata"]["name"] = json!("checkout-peer");
        peer["metadata"]["resourceVersion"] = json!("p-c");
        peer["spec"]["containers"][0]["ports"][0]["containerPort"] = json!(9090);
        shot["objects"].as_array_mut().unwrap().push(peer);

        let mut binding = shot["confirmed_bindings"][0].clone();
        binding["metadata"]["uid"] = json!("pod-c");
        binding["metadata"]["name"] = json!("checkout-peer");
        shot["confirmed_bindings"]
            .as_array_mut()
            .unwrap()
            .push(binding);
    }
    for addr in [POD_IP, "192.0.2.8:8080", "192.0.2.8:9090"] {
        assert_eq!(
            run_shots(A, &["direct-pod", addr, "8", "25"], &collision),
            Err(OwnersError::Entity(EntityError::AmbiguousHistory))
        );
    }
}

#[test]
fn half_open_boundaries_coalescing_and_huge_window_without_ms_scan() {
    // Exact certified interval [10, 20) -> single known segment, no gaps.
    let exact = run_owners(A, &["direct-pod", POD_IP, "10", "20"], SHOTS, BUDGET).unwrap();
    assert_eq!(exact["segments"].as_array().unwrap().len(), 1);
    assert_eq!(exact["segments"][0]["status"], "known");
    assert_eq!(exact["segments"][0]["from_ms"], 10);
    assert_eq!(exact["segments"][0]["until_ms"], 20);
    assert_eq!(exact["segments"][0]["pod_uid"], "pod-a");

    // Strictly interior window [15, 19) exercises earlier-covering lookup (at).
    let interior = run_owners(A, &["direct-pod", POD_IP, "15", "19"], SHOTS, BUDGET).unwrap();
    assert_eq!(interior["segments"].as_array().unwrap().len(), 1);
    assert_eq!(interior["segments"][0]["from_ms"], 15);
    assert_eq!(interior["segments"][0]["until_ms"], 19);
    assert_eq!(interior["segments"][0]["pod_uid"], "pod-a");

    // Last certified millisecond [19, 20).
    let tail = run_owners(A, &["direct-pod", POD_IP, "19", "20"], SHOTS, BUDGET).unwrap();
    assert_eq!(tail["segments"].as_array().unwrap().len(), 1);
    assert_eq!(tail["segments"][0]["pod_uid"], "pod-a");

    // Exact gap and exclusive-end boundary checks.
    for (from, until) in [("9", "10"), ("20", "30"), ("40", "41")] {
        let gap = run_owners(A, &["direct-pod", POD_IP, from, until], SHOTS, BUDGET).unwrap();
        assert_eq!(
            gap["segments"],
            json!([{"from_ms": from.parse::<i64>().unwrap(), "until_ms": until.parse::<i64>().unwrap(), "status": "unknown"}])
        );
    }

    // Clipped on both sides across the gap: [19, 31).
    let across = run_owners(A, &["direct-pod", POD_IP, "19", "31"], SHOTS, BUDGET).unwrap();
    let bounds: Vec<_> = across["segments"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| {
            (
                s["from_ms"].as_i64().unwrap(),
                s["until_ms"].as_i64().unwrap(),
                s["status"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        bounds,
        [(19, 20, "known"), (20, 30, "unknown"), (30, 31, "known")]
    );

    // Full i64 range completes immediately without millisecond enumeration.
    let min_s = i64::MIN.to_string();
    let max_s = i64::MAX.to_string();
    let huge = run_owners(A, &["direct-pod", POD_IP, &min_s, &max_s], SHOTS, BUDGET).unwrap();
    let huge_bounds: Vec<_> = huge["segments"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| {
            (
                s["from_ms"].as_i64().unwrap(),
                s["until_ms"].as_i64().unwrap(),
                s["status"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        huge_bounds,
        [
            (i64::MIN, 10, "unknown"),
            (10, 20, "known"),
            (20, 30, "unknown"),
            (30, 40, "known"),
            (40, i64::MAX, "unknown"),
        ]
    );

    // Zero-gap adjacent identical witnesses coalesce; a 1ms read window keeps its gap.
    let base = snapshots().remove(0);
    let instant_shots: Vec<Value> = [10, 20, 30]
        .into_iter()
        .map(|ts| {
            let mut s = base.clone();
            s["requested_ms"] = json!(ts);
            s["received_ms"] = json!(ts);
            s
        })
        .collect();
    let coalesced = run_shots(A, &["direct-pod", POD_IP, "10", "30"], &instant_shots).unwrap();
    assert_eq!(coalesced["segments"].as_array().unwrap().len(), 1);
    assert_eq!(coalesced["segments"][0]["from_ms"], 10);
    assert_eq!(coalesced["segments"][0]["until_ms"], 30);
    assert_eq!(coalesced["segments"][0]["pod_uid"], "pod-a");

    let mut gapped_read = instant_shots;
    gapped_read[1]["received_ms"] = json!(21);
    let split = run_shots(A, &["direct-pod", POD_IP, "10", "30"], &gapped_read).unwrap();
    let split_bounds: Vec<_> = split["segments"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| {
            (
                s["from_ms"].as_i64().unwrap(),
                s["until_ms"].as_i64().unwrap(),
                s["status"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        split_bounds,
        [(10, 20, "known"), (20, 21, "unknown"), (21, 30, "known")]
    );

    // Unmatched IP returns one unknown segment across the window.
    let absent = run_owners(A, &["direct-pod", "192.0.2.99", "8", "42"], SHOTS, BUDGET).unwrap();
    assert_eq!(
        absent["segments"],
        json!([{"from_ms": 8, "until_ms": 42, "status": "unknown"}])
    );

    // Empty or inverted half-open windows are rejected.
    for (from, until) in [("10", "10"), ("20", "10")] {
        assert!(matches!(
            parse_query(&["direct-pod", POD_IP, from, until]),
            Err(OwnersError::InvalidInput(_))
        ));
    }
}

#[test]
fn distinguishes_direct_pod_path_from_untrusted_instance_and_rejects_bad_inputs() {
    for mode in ["untrusted-instance", "instance"] {
        for addr in [POD_IP, ENDPOINT] {
            let err = run_owners(A, &[mode, addr, "8", "42"], SHOTS, BUDGET).unwrap_err();
            assert_eq!(err, OwnersError::UntrustedInstance);
            assert_no_object_details(&err.to_string());
        }
    }

    for mode in ["pod", "vip", ""] {
        assert!(matches!(
            parse_query(&[mode, POD_IP, "8", "42"]),
            Err(OwnersError::InvalidInput(_))
        ));
    }

    // hostNetwork Pods cannot establish a direct Pod IP path.
    let mut host_net = snapshots();
    host_net[0]["objects"][0]["spec"]["hostNetwork"] = json!(true);
    host_net[1]["objects"][0]["spec"]["hostNetwork"] = json!(true);
    let err = run_shots(A, &["direct-pod", POD_IP, "8", "42"], &host_net).unwrap_err();
    assert!(matches!(err, OwnersError::Import(Error::Evidence(_))));
    assert_no_object_details(&err.to_string());

    // A Service VIP is not a direct Pod IP in these snapshots.
    let vip = run_owners(
        A,
        &["direct-pod", "10.96.0.42:80", "8", "42"],
        SHOTS,
        BUDGET,
    )
    .unwrap();
    assert_eq!(
        vip["segments"],
        json!([{"from_ms": 8, "until_ms": 42, "status": "unknown"}])
    );

    // Reject non-canonical, wildcard, loopback, broadcast, mapped IPv6 and DNS inputs.
    for invalid in [
        "",
        "checkout-pod",
        "192.0.2.0/24",
        "192.0.2.8:0",
        "0.0.0.0",
        "0.0.0.0:8080",
        "224.0.0.1",
        "127.0.0.1",
        "255.255.255.255",
        "::1",
        "::ffff:192.0.2.8",
        "[::ffff:192.0.2.8]:8080",
        "[2001:0db8::8]:8080",
    ] {
        assert!(
            matches!(
                parse_query(&["direct-pod", invalid, "8", "42"]),
                Err(OwnersError::InvalidInput(_))
            ),
            "accepted invalid address {invalid}"
        );
    }
}

#[test]
fn wrong_tenant_cluster_namespace_and_reserved_scope_never_leak_details() {
    for foreign in [
        B,
        EntityScope {
            scope: ScopeId(0),
            ..A
        },
        EntityScope {
            scope: ScopeId(1),
            ..A
        },
        EntityScope {
            cluster: Some("west"),
            ..A
        },
        EntityScope {
            namespace: "dev",
            ..A
        },
    ] {
        let err =
            run_owners(foreign, &["direct-pod", POD_IP, "8", "42"], SHOTS, BUDGET).unwrap_err();
        assert_eq!(err, OwnersError::Entity(EntityError::ScopeMismatch));
        assert_no_object_details(&err.to_string());
    }

    let no_cluster = EntityScope { cluster: None, ..A };
    let err = run_owners(
        no_cluster,
        &["direct-pod", POD_IP, "8", "42"],
        SHOTS,
        BUDGET,
    )
    .unwrap_err();
    assert!(matches!(err, OwnersError::InvalidInput(_)));
    assert_no_object_details(&err.to_string());

    // A single foreign-scope snapshot or foreign-namespace object rejects the
    // whole capture with zero leaked details.
    let mut mixed_scope = snapshots();
    mixed_scope[2]["scope"] = json!(3);
    let err = run_shots(A, &["direct-pod", POD_IP, "8", "42"], &mixed_scope).unwrap_err();
    assert_eq!(err, OwnersError::Entity(EntityError::ScopeMismatch));
    assert_no_object_details(&err.to_string());

    let mut mixed_ns = snapshots();
    mixed_ns[3]["objects"][0]["metadata"]["namespace"] = json!("other");
    let err = run_shots(A, &["direct-pod", POD_IP, "8", "42"], &mixed_ns).unwrap_err();
    assert_eq!(err, OwnersError::Entity(EntityError::ScopeMismatch));
    assert_no_object_details(&err.to_string());
}

#[test]
fn uncertified_node_or_broken_hop_fails_closed_or_leaves_unknown_gap() {
    // Missing or mismatched confirmed_bindings cannot fall back to spec.nodeName.
    for (pointer, value) in [
        ("/confirmed_bindings", json!([])),
        ("/confirmed_bindings/0/target/uid", json!("node-wrong")),
        ("/confirmed_bindings/0/target/uid", json!("")),
        ("/confirmed_bindings/0/metadata/uid", json!("pod-wrong")),
        ("/objects/0/spec/nodeName", json!("other-node")),
    ] {
        let mut shots = snapshots();
        *shots[1].pointer_mut(pointer).unwrap() = value;
        let err = run_shots(A, &["direct-pod", POD_IP, "8", "42"], &shots).unwrap_err();
        assert!(
            matches!(err, OwnersError::Import(Error::Evidence(_))),
            "unexpected result for {pointer}: {err:?}"
        );
        assert_no_object_details(&err.to_string());
    }
    let mut null_target = snapshots();
    *null_target[1]
        .pointer_mut("/confirmed_bindings/0/target/uid")
        .unwrap() = Value::Null;
    let err = run_shots(A, &["direct-pod", POD_IP, "8", "42"], &null_target).unwrap_err();
    assert!(matches!(err, OwnersError::Import(Error::Json { .. })));
    assert_no_object_details(&err.to_string());

    // Changed Node resourceVersion leaves [10, 20) uncertified without leaking
    // pod-a/node-a/deployment-a, while [30, 40) remains proven for pod-b.
    let mut changed_node = snapshots();
    changed_node[1]["objects"][3]["metadata"]["resourceVersion"] = json!("n-changed");
    let out = run_shots(A, &["direct-pod", POD_IP, "8", "42"], &changed_node).unwrap();
    let rendered = out.to_string();
    for hidden in ["pod-a", "node-a", "rs-a", "deployment-a"] {
        assert!(!rendered.contains(hidden), "leaked {hidden} in {rendered}");
    }
    assert_eq!(
        out["segments"],
        json!([
            {"from_ms": 8, "until_ms": 30, "status": "unknown"},
            {
                "from_ms": 30, "until_ms": 40, "status": "known",
                "placement_via": "confirmed_binding",
                "pod_uid": "pod-b", "pod": "checkout-pod", "instance": ENDPOINT,
                "node_uid": "node-b", "replica_set_uid": "rs-b", "deployment_uid": "deployment-b",
                "phase": null
            },
            {"from_ms": 40, "until_ms": 42, "status": "unknown"}
        ])
    );

    // Two-snapshot capture with a changed Node resourceVersion certifies no
    // interval at all -> single unknown gap with zero leaked object details.
    changed_node.truncate(2);
    let none = run_shots(A, &["direct-pod", POD_IP, "8", "42"], &changed_node).unwrap();
    assert_eq!(
        none["segments"],
        json!([{"from_ms": 8, "until_ms": 42, "status": "unknown"}])
    );
    assert_no_object_details(&none["segments"].to_string());

    // A Node marked with deletionTimestamp cannot certify an interval.
    let mut deleting_node = snapshots();
    deleting_node[1]["objects"][3]["metadata"]["resourceVersion"] = json!("n-deleting");
    deleting_node[1]["objects"][3]["metadata"]["deletionTimestamp"] = json!("1970-01-01T00:00:01Z");
    let del = run_shots(A, &["direct-pod", POD_IP, "8", "42"], &deleting_node).unwrap();
    assert_eq!(
        del["segments"][0],
        json!({"from_ms": 8, "until_ms": 30, "status": "unknown"})
    );
    assert_eq!(del["segments"][1]["pod_uid"], "pod-b");
}

#[test]
fn enforces_input_index_and_output_budgets() {
    let oversized = vec![b' '; MAX_INPUT_BYTES + 1];
    assert_eq!(
        run_owners(A, &["direct-pod", POD_IP, "8", "42"], &oversized, BUDGET),
        Err(OwnersError::Entity(EntityError::Budget))
    );

    for tiny in [0, 64, 256, 1024, 2048] {
        assert_eq!(
            run_owners(A, &["direct-pod", POD_IP, "8", "42"], SHOTS, tiny),
            Err(OwnersError::Entity(EntityError::Budget))
        );
    }
}
