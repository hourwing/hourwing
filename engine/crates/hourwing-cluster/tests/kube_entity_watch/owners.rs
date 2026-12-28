// SPDX-License-Identifier: Apache-2.0
//! Exercise directory-free --pod-owners with the native LIST/WATCH capture
//! across IP/socket reuse, disconnect/relist, unconfirmed bindings, shared IP
//! ambiguity, port differences, half-open windows, bad sources, wrong tenants
//! and budgets.

use super::*;
use hourwing_tablet_contract::entity_events::PodQuery;
use import::import_watch_history;
use owners::{parse, report, Error as OwnersError, Query};

const POD_IP: &str = "192.0.2.8";
const SNAPSHOTS: &[u8] = include_bytes!("../../examples/kube_entity_history/snapshots.json");

fn parse_cli(args: &[&str]) -> Result<bool, OwnersError> {
    let owned: Vec<String> = args.iter().map(ToString::to_string).collect();
    Ok(parse(&owned)?.is_some())
}

fn run_cli(args: &[&str], capture: &[u8], budget: usize) -> Result<Value, OwnersError> {
    let owned: Vec<String> = args.iter().map(ToString::to_string).collect();
    let (owner, query) = parse(&owned)?.expect("owners command");
    let bytes = report(owner, query, capture, budget)?;
    assert_eq!(bytes.last(), Some(&b'\n'));
    Ok(serde_json::from_slice(&bytes).unwrap())
}

fn run_owners(
    owner: EntityScope<'_>,
    args: &[&str],
    capture: &[u8],
    budget: usize,
) -> Result<Value, OwnersError> {
    let owned: Vec<String> = args.iter().map(ToString::to_string).collect();
    let query = Query::parse(&owned)?;
    let bytes = report(owner, query, capture, budget)?;
    assert_eq!(bytes.last(), Some(&b'\n'));
    Ok(serde_json::from_slice(&bytes).unwrap())
}

fn run_segments(
    owner: EntityScope<'_>,
    args: &[&str],
    segments: &[Value],
) -> Result<Value, OwnersError> {
    let bytes = serde_json::to_vec(segments).unwrap();
    run_owners(owner, args, &bytes, BUDGET)
}

fn known_segment(from_ms: i64, until_ms: i64, pod_uid: &str, instance: &str) -> Value {
    json!({
        "from_ms": from_ms,
        "until_ms": until_ms,
        "status": "known",
        "placement_via": "confirmed_binding",
        "pod_uid": pod_uid,
        "pod": "checkout-pod",
        "instance": instance,
        "node_uid": "node-a",
        "replica_set_uid": "rs-a",
        "deployment_uid": "deployment-a",
        "phase": "Running"
    })
}

fn unknown_segment(from_ms: i64, until_ms: i64) -> Value {
    json!({"from_ms": from_ms, "until_ms": until_ms, "status": "unknown"})
}

fn assert_no_object_details(text: &str) {
    for secret in [
        "pod-a",
        "pod-b",
        "pod-c",
        "node-a",
        "rs-a",
        "deployment-a",
        "checkout-pod",
        "checkout-peer",
        POD_IP,
    ] {
        assert!(
            !text.contains(secret),
            "unexpected detail `{secret}` leaked in `{text}`"
        );
    }
}

#[test]
fn bundled_capture_resolves_two_generations_and_gap_matching_pod_history() {
    let expected_segments = json!([
        unknown_segment(8, 16),
        known_segment(16, 20, "pod-a", ENDPOINT),
        unknown_segment(20, 30),
        known_segment(30, 40, "pod-b", ENDPOINT),
        unknown_segment(40, 42),
    ]);

    for (addr, kind) in [(POD_IP, "pod_ip"), (ENDPOINT, "pod_socket")] {
        let out = run_cli(
            &[
                "--pod-owners",
                "2",
                "east",
                "prod",
                "direct-pod",
                addr,
                "8",
                "42",
            ],
            CAPTURE,
            BUDGET,
        )
        .unwrap();
        assert_eq!(
            out,
            json!({
                "scope": 2,
                "cluster": "east",
                "namespace": "prod",
                "address": addr,
                "address_kind": kind,
                "path_mode": "direct_pod",
                "from_ms": 8,
                "until_ms": 42,
                "segments": expected_segments
            })
        );
    }

    // Cross-check every millisecond in [8, 42) against the paired PodHistory.
    let (history, pods) = import_watch_history(OWNER, CAPTURE, BUDGET, Some(BUDGET)).unwrap();
    let pods = pods.unwrap();
    let dir = directory();
    let selection = history
        .select(
            &dir,
            OWNER.scope,
            WM,
            None,
            TimeRange::half_open(8, 42).unwrap(),
            query(Entity::Instance(ENDPOINT)),
        )
        .unwrap();
    let out = run_owners(OWNER, &["direct-pod", POD_IP, "8", "42"], CAPTURE, BUDGET).unwrap();
    for seg in out["segments"].as_array().unwrap() {
        let from = seg["from_ms"].as_i64().unwrap();
        let until = seg["until_ms"].as_i64().unwrap();
        for ms in from..until {
            let selected = selection.placement_at(ID, ms);
            match seg["status"].as_str().unwrap() {
                "unknown" => {
                    assert!(selected.is_none());
                    for uid in ["pod-a", "pod-b"] {
                        let q = PodQuery {
                            owner: OWNER,
                            pod_uid: uid,
                            max_bytes: BUDGET,
                        };
                        assert!(pods.at(q, ms).unwrap().is_none());
                    }
                }
                "known" => {
                    let path = selected.unwrap();
                    let uid = seg["pod_uid"].as_str().unwrap();
                    assert_eq!(path.pod_uid, uid);
                    assert_eq!(path.node_uid, seg["node_uid"].as_str().unwrap());
                    assert_eq!(path.deployment_uid, seg["deployment_uid"].as_str().unwrap());
                    let q = PodQuery {
                        owner: OWNER,
                        pod_uid: uid,
                        max_bytes: BUDGET,
                    };
                    assert_eq!(pods.at(q, ms).unwrap().unwrap().placement(), Some(path));
                }
                other => panic!("unexpected status {other}"),
            }
        }
    }

    // Moving pod-b to a new IP neither hides pod-a's past ownership nor
    // extrapolates pod-b's current IP backwards onto [16, 20).
    let mut moved = segment();
    moved["watch"][2]["events"][2]["object"]["status"]["podIP"] = json!("192.0.2.9");
    let old_ip = run_segments(OWNER, &["direct-pod", POD_IP, "8", "42"], &[moved.clone()]).unwrap();
    assert_eq!(
        old_ip["segments"],
        json!([
            unknown_segment(8, 16),
            known_segment(16, 20, "pod-a", ENDPOINT),
            unknown_segment(20, 42),
        ])
    );
    let new_ip = run_segments(OWNER, &["direct-pod", "192.0.2.9", "8", "42"], &[moved]).unwrap();
    assert_eq!(
        new_ip["segments"],
        json!([
            unknown_segment(8, 30),
            known_segment(30, 40, "pod-b", "192.0.2.9:8080"),
            unknown_segment(40, 42),
        ])
    );
}

#[test]
fn disconnect_relist_unconfirmed_binding_and_late_receipt_follow_watch_evidence() {
    let mut first = segment();
    first["watch"][2]["continuous"] = json!(false);
    let mut fresh = segment();
    fresh["requested_ms"] = json!(49);
    fresh["observed_ms"] = json!(50);
    fresh["lists"][0]["items"][0]["metadata"]["resourceVersion"] = json!("a");
    fresh["watch"] = json!([cut(60)]);
    let mut pair = [first, fresh];

    // Also verifies candidate collection from PodList items with omitted kind.
    let relisted = run_segments(OWNER, &["direct-pod", POD_IP, "16", "62"], &pair).unwrap();
    assert_eq!(
        relisted["segments"],
        json!([
            known_segment(16, 20, "pod-a", ENDPOINT),
            unknown_segment(20, 50),
            known_segment(50, 60, "pod-a", ENDPOINT),
            unknown_segment(60, 62),
        ])
    );

    // Relisting without a fresh confirmed Binding cannot certify [50, 60).
    pair[1]["confirmed_bindings"] = json!([]);
    let unbound_relist = run_segments(OWNER, &["direct-pod", POD_IP, "16", "62"], &pair).unwrap();
    assert_eq!(
        unbound_relist["segments"],
        json!([
            known_segment(16, 20, "pod-a", ENDPOINT),
            unknown_segment(20, 62),
        ])
    );

    // Unconfirmed bindings across the whole capture leave only an unknown gap
    // with no leaked object details.
    let mut unconfirmed = segment();
    unconfirmed["confirmed_bindings"] = json!([]);
    unconfirmed["watch"][2]["confirmed_bindings"] = json!([]);
    let empty = run_segments(OWNER, &["direct-pod", POD_IP, "8", "42"], &[unconfirmed]).unwrap();
    assert_eq!(empty["segments"], json!([unknown_segment(8, 42)]));
    assert_no_object_details(&empty["segments"].to_string());

    // A late confirmed Binding in batch 0 cannot backdate placement to [10, 15).
    let mut unchanged_rv = segment();
    unchanged_rv["watch"][0]["events"] = json!([]);
    let bound_at_list = run_segments(
        OWNER,
        &["direct-pod", POD_IP, "10", "20"],
        &[unchanged_rv.clone()],
    )
    .unwrap();
    assert_eq!(
        bound_at_list["segments"],
        json!([
            known_segment(10, 15, "pod-a", ENDPOINT),
            unknown_segment(15, 16),
            known_segment(16, 20, "pod-a", ENDPOINT),
        ])
    );

    let receipt = unchanged_rv["confirmed_bindings"].take();
    unchanged_rv["confirmed_bindings"] = json!([]);
    unchanged_rv["watch"][0]["confirmed_bindings"] = receipt;
    let late = run_segments(OWNER, &["direct-pod", POD_IP, "10", "20"], &[unchanged_rv]).unwrap();
    assert_eq!(
        late["segments"],
        json!([
            unknown_segment(10, 16),
            known_segment(16, 20, "pod-a", ENDPOINT),
        ])
    );
}

#[test]
fn port_differences_ipv6_and_shared_ip_ambiguity_follow_watch_evidence() {
    // Sequential IP reuse with a different metrics port: bare IP reports both
    // generations; exact socket queries isolate each port.
    let mut port_reuse = segment();
    port_reuse["watch"][2]["events"][1]["object"]["spec"]["containers"][0]["ports"][0]
        ["containerPort"] = json!(9090);
    port_reuse["watch"][2]["events"][2]["object"]["spec"]["containers"][0]["ports"][0]
        ["containerPort"] = json!(9090);
    let by_ip = run_segments(
        OWNER,
        &["direct-pod", POD_IP, "8", "42"],
        &[port_reuse.clone()],
    )
    .unwrap();
    assert_eq!(
        by_ip["segments"],
        json!([
            unknown_segment(8, 16),
            known_segment(16, 20, "pod-a", "192.0.2.8:8080"),
            unknown_segment(20, 30),
            known_segment(30, 40, "pod-b", "192.0.2.8:9090"),
            unknown_segment(40, 42),
        ])
    );
    let by_8080 = run_segments(
        OWNER,
        &["direct-pod", "192.0.2.8:8080", "8", "42"],
        &[port_reuse.clone()],
    )
    .unwrap();
    assert_eq!(
        by_8080["segments"],
        json!([
            unknown_segment(8, 16),
            known_segment(16, 20, "pod-a", "192.0.2.8:8080"),
            unknown_segment(20, 42),
        ])
    );
    let by_9090 = run_segments(
        OWNER,
        &["direct-pod", "192.0.2.8:9090", "8", "42"],
        &[port_reuse],
    )
    .unwrap();
    assert_eq!(
        by_9090["segments"],
        json!([
            unknown_segment(8, 30),
            known_segment(30, 40, "pod-b", "192.0.2.8:9090"),
            unknown_segment(40, 42),
        ])
    );

    // IPv6 direct Pod IP and bracketed socket.
    let mut ipv6 = segment();
    ipv6["lists"][0]["items"][0]["status"]["podIP"] = json!("2001:db8::8");
    ipv6["watch"][0]["events"][0]["object"]["status"]["podIP"] = json!("2001:db8::8");
    ipv6["watch"][2]["events"][0]["object"]["status"]["podIP"] = json!("2001:db8::8");
    ipv6["watch"][2]["events"][2]["object"]["status"]["podIP"] = json!("2001:db8::8");
    let v6_ip = run_segments(
        OWNER,
        &["direct-pod", "2001:db8::8", "8", "42"],
        &[ipv6.clone()],
    )
    .unwrap();
    assert_eq!(v6_ip["address_kind"], "pod_ip");
    assert_eq!(v6_ip["segments"][1]["instance"], "[2001:db8::8]:8080");
    assert_eq!(v6_ip["segments"][3]["pod_uid"], "pod-b");
    let v6_sock = run_segments(
        OWNER,
        &["direct-pod", "[2001:db8::8]:8080", "8", "42"],
        &[ipv6],
    )
    .unwrap();
    assert_eq!(v6_sock["address_kind"], "pod_socket");
    assert_eq!(v6_sock["segments"][1]["pod_uid"], "pod-a");
    assert_eq!(v6_sock["segments"][3]["pod_uid"], "pod-b");

    // Two distinct live Pods sharing one podIP concurrently (even on distinct
    // ports) are excluded by watch import evidence -> unknown across both IP
    // and socket queries with zero leaked Pod details.
    let mut shared_ip = segment();
    shared_ip["watch"].as_array_mut().unwrap().truncate(2);
    let mut peer = shared_ip["lists"][0]["items"][0].clone();
    peer["metadata"]["uid"] = json!("pod-c");
    peer["metadata"]["name"] = json!("checkout-peer");
    peer["metadata"]["resourceVersion"] = json!("p-c");
    peer["spec"]["containers"][0]["ports"][0]["containerPort"] = json!(9090);
    shared_ip["lists"][0]["items"]
        .as_array_mut()
        .unwrap()
        .push(peer);
    let mut peer_binding = shared_ip["confirmed_bindings"][0].clone();
    peer_binding["metadata"]["uid"] = json!("pod-c");
    peer_binding["metadata"]["name"] = json!("checkout-peer");
    shared_ip["confirmed_bindings"]
        .as_array_mut()
        .unwrap()
        .push(peer_binding);
    for addr in [POD_IP, "192.0.2.8:8080", "192.0.2.8:9090"] {
        let out = run_segments(
            OWNER,
            &["direct-pod", addr, "8", "25"],
            std::slice::from_ref(&shared_ip),
        )
        .unwrap();
        assert_eq!(out["segments"], json!([unknown_segment(8, 25)]));
        assert_no_object_details(&out["segments"].to_string());
    }

    // Transient unbound peer on another port inside batch 2 breaks IP evidence
    // for [20, 30) without leaking the peer UID.
    let mut transient = segment();
    let mut peer = transient["watch"][2]["events"][2]["object"].take();
    peer["metadata"]["name"] = json!("checkout-peer");
    peer["spec"]["containers"][0]["ports"][0]["containerPort"] = json!(9090);
    transient["watch"][2]["events"] = json!([
        {"type": "ADDED", "object": peer},
        {"type": "DELETED", "object": peer}
    ]);
    transient["watch"][2]["confirmed_bindings"] = json!([]);
    let out = run_segments(OWNER, &["direct-pod", POD_IP, "16", "40"], &[transient]).unwrap();
    assert_eq!(
        out["segments"],
        json!([
            known_segment(16, 20, "pod-a", ENDPOINT),
            unknown_segment(20, 30),
            known_segment(30, 40, "pod-a", ENDPOINT),
        ])
    );
    assert!(!out.to_string().contains("pod-b"));
}

#[test]
fn half_open_boundaries_coalescing_and_huge_window_without_ms_scan() {
    // Exact certified interval [16, 20) and strictly interior [17, 19).
    let exact = run_owners(OWNER, &["direct-pod", POD_IP, "16", "20"], CAPTURE, BUDGET).unwrap();
    assert_eq!(
        exact["segments"],
        json!([known_segment(16, 20, "pod-a", ENDPOINT)])
    );

    let interior = run_owners(OWNER, &["direct-pod", POD_IP, "17", "19"], CAPTURE, BUDGET).unwrap();
    assert_eq!(
        interior["segments"],
        json!([known_segment(17, 19, "pod-a", ENDPOINT)])
    );

    // Clipped across the gap [19, 31).
    let across = run_owners(OWNER, &["direct-pod", POD_IP, "19", "31"], CAPTURE, BUDGET).unwrap();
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

    // Full i64 range completes without millisecond enumeration.
    let min_s = i64::MIN.to_string();
    let max_s = i64::MAX.to_string();
    let huge = run_owners(
        OWNER,
        &["direct-pod", POD_IP, &min_s, &max_s],
        CAPTURE,
        BUDGET,
    )
    .unwrap();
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
            (i64::MIN, 16, "unknown"),
            (16, 20, "known"),
            (20, 30, "unknown"),
            (30, 40, "known"),
            (40, i64::MAX, "unknown"),
        ]
    );

    // Zero-gap continuous watch cuts coalesce; a 1ms cut uncertainty keeps its gap.
    let mut zero_gap = segment();
    zero_gap["watch"] = json!([
        {"continuous": true, "through_ms": 20, "observed_ms": 20, "events": []},
        {"continuous": true, "through_ms": 30, "observed_ms": 30, "events": []}
    ]);
    let coalesced = run_segments(
        OWNER,
        &["direct-pod", POD_IP, "10", "30"],
        &[zero_gap.clone()],
    )
    .unwrap();
    assert_eq!(
        coalesced["segments"],
        json!([known_segment(10, 30, "pod-a", ENDPOINT)])
    );

    zero_gap["watch"][0]["observed_ms"] = json!(21);
    let split = run_segments(OWNER, &["direct-pod", POD_IP, "10", "30"], &[zero_gap]).unwrap();
    assert_eq!(
        split["segments"],
        json!([
            known_segment(10, 20, "pod-a", ENDPOINT),
            unknown_segment(20, 21),
            known_segment(21, 30, "pod-a", ENDPOINT),
        ])
    );

    // Unmatched IP and Service VIP return one unknown segment.
    for addr in ["192.0.2.99", "10.96.0.42:80"] {
        let absent = run_owners(OWNER, &["direct-pod", addr, "8", "42"], CAPTURE, BUDGET).unwrap();
        assert_eq!(absent["segments"], json!([unknown_segment(8, 42)]));
    }

    // Empty or inverted half-open windows are rejected.
    for (from, until) in [("10", "10"), ("20", "10")] {
        let owned = ["direct-pod", POD_IP, from, until].map(str::to_owned);
        assert!(matches!(
            Query::parse(&owned),
            Err(OwnersError::InvalidInput(_))
        ));
    }
}

#[test]
fn rejects_untrusted_instance_bad_inputs_foreign_scope_bad_source_and_budgets() {
    // Non-owners commands pass through parse() untouched; malformed --pod-owners fails.
    for other in [
        &["--pod-uid-history", "2", "east", "prod", "pod-a", "8", "42"][..],
        &["2", "east", "prod", "dir.json", METRIC, ENDPOINT, "19"][..],
    ] {
        assert!(!parse_cli(other).unwrap());
    }
    for bad_cli in [
        &["--pod-owners", "2", "east"][..],
        &[
            "--pod-owners",
            "bad",
            "east",
            "prod",
            "direct-pod",
            POD_IP,
            "8",
            "42",
        ][..],
        &[
            "--pod-owners",
            "2",
            "east",
            "prod",
            "direct-pod",
            POD_IP,
            "8",
        ][..],
    ] {
        assert!(matches!(
            parse_cli(bad_cli),
            Err(OwnersError::InvalidInput(_))
        ));
    }

    // Never treat an arbitrary/untrusted instance as a direct Pod address.
    for mode in ["untrusted-instance", "instance"] {
        for addr in [POD_IP, ENDPOINT] {
            let err = run_owners(OWNER, &[mode, addr, "8", "42"], CAPTURE, BUDGET).unwrap_err();
            assert_eq!(err, OwnersError::UntrustedInstance);
            assert_no_object_details(&err.to_string());
        }
    }
    for mode in ["pod", "vip", ""] {
        let owned = [mode, POD_IP, "8", "42"].map(str::to_owned);
        assert!(matches!(
            Query::parse(&owned),
            Err(OwnersError::InvalidInput(_))
        ));
    }
    for invalid in [
        "",
        "checkout-pod",
        "192.0.2.0/24",
        "192.0.2.8:0",
        "0.0.0.0",
        "127.0.0.1",
        "224.0.0.1",
        "255.255.255.255",
        "::1",
        "::ffff:192.0.2.8",
        "[2001:0db8::8]:8080",
    ] {
        let owned = ["direct-pod", invalid, "8", "42"].map(str::to_owned);
        assert!(
            matches!(Query::parse(&owned), Err(OwnersError::InvalidInput(_))),
            "accepted invalid address {invalid}"
        );
    }

    // hostNetwork Pod cannot establish direct Pod ownership.
    let mut host_net = segment();
    host_net["lists"][0]["items"][0]["spec"]["hostNetwork"] = json!(true);
    host_net["watch"] = json!([cut(20)]);
    let host_out = run_segments(OWNER, &["direct-pod", POD_IP, "8", "22"], &[host_net]).unwrap();
    assert_eq!(host_out["segments"], json!([unknown_segment(8, 22)]));
    assert_no_object_details(&host_out["segments"].to_string());

    // Wrong tenant, reserved scope, cluster or namespace fail closed without leaking details.
    for foreign in [
        EntityScope {
            scope: ScopeId(3),
            ..OWNER
        },
        EntityScope {
            scope: ScopeId(0),
            ..OWNER
        },
        EntityScope {
            scope: ScopeId(1),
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
        let err =
            run_owners(foreign, &["direct-pod", POD_IP, "8", "42"], CAPTURE, BUDGET).unwrap_err();
        assert_eq!(err, OwnersError::Entity(EntityError::ScopeMismatch));
        assert_no_object_details(&err.to_string());
    }
    let no_cluster = EntityScope {
        cluster: None,
        ..OWNER
    };
    let err = run_owners(
        no_cluster,
        &["direct-pod", POD_IP, "8", "42"],
        CAPTURE,
        BUDGET,
    )
    .unwrap_err();
    assert!(matches!(err, OwnersError::InvalidInput(_)));
    assert_no_object_details(&err.to_string());

    // Wrong source format (snapshots.json), cached read, conflicting Binding,
    // and foreign namespace inside watch events are rejected without leaking details.
    let snap_err =
        run_owners(OWNER, &["direct-pod", POD_IP, "8", "42"], SNAPSHOTS, BUDGET).unwrap_err();
    assert!(matches!(snap_err, OwnersError::Import(Error::Json { .. })));
    assert_no_object_details(&snap_err.to_string());

    let mut cached = segment();
    cached["read_consistency"] = json!("cached");
    let cached_err =
        run_segments(OWNER, &["direct-pod", POD_IP, "8", "42"], &[cached]).unwrap_err();
    assert!(matches!(
        cached_err,
        OwnersError::Import(Error::Evidence(_))
    ));
    assert_no_object_details(&cached_err.to_string());

    let mut conflict = segment();
    let mut bad_binding = conflict["confirmed_bindings"][0].clone();
    bad_binding["target"]["uid"] = json!("other-node");
    conflict["watch"][1]["confirmed_bindings"] = json!([bad_binding]);
    let conflict_err =
        run_segments(OWNER, &["direct-pod", POD_IP, "8", "42"], &[conflict]).unwrap_err();
    assert!(matches!(
        conflict_err,
        OwnersError::Import(Error::Evidence(_))
    ));
    assert_no_object_details(&conflict_err.to_string());

    let mut foreign_event = segment();
    foreign_event["watch"][2]["events"][1]["object"]["metadata"]["namespace"] = json!("dev");
    let foreign_err =
        run_segments(OWNER, &["direct-pod", POD_IP, "8", "42"], &[foreign_event]).unwrap_err();
    assert_eq!(foreign_err, OwnersError::Entity(EntityError::ScopeMismatch));
    assert_no_object_details(&foreign_err.to_string());

    // Enforce input, working memory and output budgets.
    let oversized = vec![b' '; MAX_INPUT_BYTES + 1];
    assert_eq!(
        run_owners(
            OWNER,
            &["direct-pod", POD_IP, "8", "42"],
            &oversized,
            BUDGET
        ),
        Err(OwnersError::Entity(EntityError::Budget))
    );
    let owned = ["direct-pod", POD_IP, "8", "42"].map(str::to_owned);
    let q = Query::parse(&owned).unwrap();
    let full_len = report(OWNER, q, CAPTURE, BUDGET).unwrap().len();
    for tiny in [0, 64, 256, 1024, 2048, (full_len - 1) * 4] {
        assert_eq!(
            report(OWNER, q, CAPTURE, tiny),
            Err(OwnersError::Entity(EntityError::Budget))
        );
    }
}
