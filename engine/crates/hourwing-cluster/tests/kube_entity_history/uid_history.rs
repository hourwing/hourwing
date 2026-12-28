// SPDX-License-Identifier: Apache-2.0
//! Exercise --pod-uid-history across same-name replacement, IP reuse,
//! multi-address/node/phase changes on one UID, half-open boundaries, gaps,
//! wrong tenants, uncertified bindings, concurrent IP collisions and budgets.

use super::*;
use hourwing_tablet_contract::entity_events::{PodQuery, PodVersion};
use import::{import_history, MAX_INPUT_BYTES};
use uid_history::{report, Error as UidHistoryError, Query};

const POD_IP: &str = "192.0.2.8";

fn parse_err(args: &[&str]) -> UidHistoryError {
    let owned: Vec<String> = args.iter().map(ToString::to_string).collect();
    Query::parse(&owned).unwrap_err()
}

fn run_uid_history(
    owner: EntityScope<'_>,
    args: &[&str],
    input: &[u8],
    budget: usize,
) -> Result<Value, UidHistoryError> {
    let owned: Vec<String> = args.iter().map(ToString::to_string).collect();
    let query = Query::parse(&owned)?;
    let bytes = report(owner, query, input, budget)?;
    assert_eq!(bytes.last(), Some(&b'\n'));
    Ok(serde_json::from_slice(&bytes).unwrap())
}

fn run_shots(
    owner: EntityScope<'_>,
    args: &[&str],
    shots: &[Value],
) -> Result<Value, UidHistoryError> {
    let bytes = serde_json::to_vec(shots).unwrap();
    run_uid_history(owner, args, &bytes, BUDGET)
}

fn assert_no_details(text: &str, secrets: &[&str]) {
    for secret in secrets {
        assert!(
            !text.contains(secret),
            "unexpected detail `{secret}` leaked in `{text}`"
        );
    }
}

fn assert_no_object_details(text: &str) {
    assert_no_details(
        text,
        &[
            "pod-a",
            "pod-b",
            "pod-c",
            "node-a",
            "node-b",
            "node-c",
            "rs-a",
            "rs-b",
            "deployment-a",
            "deployment-b",
            "checkout-pod",
            "checkout-peer",
            POD_IP,
            "192.0.2.9",
        ],
    );
}

fn assert_partition(report: &Value, from_ms: i64, until_ms: i64) {
    let proven = report["proven_intervals"].as_array().unwrap();
    let unknown = report["unknown_intervals"].as_array().unwrap();
    for pair in proven.windows(2) {
        assert!(pair[0]["until_ms"].as_i64().unwrap() <= pair[1]["from_ms"].as_i64().unwrap());
    }
    for pair in unknown.windows(2) {
        assert!(pair[0]["until_ms"].as_i64().unwrap() < pair[1]["from_ms"].as_i64().unwrap());
    }
    let mut intervals = Vec::with_capacity(proven.len() + unknown.len());
    for item in proven {
        let s = item["from_ms"].as_i64().unwrap();
        let e = item["until_ms"].as_i64().unwrap();
        assert!(s < e);
        intervals.push((s, e));
    }
    for item in unknown {
        let s = item["from_ms"].as_i64().unwrap();
        let e = item["until_ms"].as_i64().unwrap();
        assert!(s < e);
        intervals.push((s, e));
    }
    intervals.sort_unstable();
    let mut cursor = from_ms;
    let mut total: i128 = 0;
    for (s, e) in intervals {
        assert_eq!(s, cursor, "gap or overlap in partition");
        total += i128::from(e) - i128::from(s);
        cursor = e;
    }
    assert_eq!(cursor, until_ms);
    assert_eq!(total, i128::from(until_ms) - i128::from(from_ms));
}

#[test]
fn same_name_replacement_and_ip_reuse_isolate_one_uid_without_leaking_peers() {
    let mut shots = snapshots();
    shots.swap(0, 4);
    let mut replay = shots[1].clone();
    replay["objects"].as_array_mut().unwrap().reverse();
    shots.push(replay);
    let data = serde_json::to_vec(&shots).unwrap();

    let out_a = run_uid_history(A, &["pod-a", "8", "42"], &data, BUDGET).unwrap();
    assert_eq!(
        out_a,
        json!({
            "scope": 2, "cluster": "east", "namespace": "prod",
            "pod_uid": "pod-a", "from_ms": 8, "until_ms": 42,
            "proven_intervals": [{
                "from_ms": 10, "until_ms": 20,
                "placement_via": "confirmed_binding",
                "pod": "checkout-pod", "pod_ip": POD_IP, "instance": ENDPOINT,
                "node_uid": "node-a", "replica_set_uid": "rs-a", "deployment_uid": "deployment-a",
                "phase": null
            }],
            "unknown_intervals": [
                {"from_ms": 8, "until_ms": 10},
                {"from_ms": 20, "until_ms": 42}
            ]
        })
    );
    assert_partition(&out_a, 8, 42);
    assert_no_details(
        &out_a.to_string(),
        &["pod-b", "node-b", "rs-b", "deployment-b"],
    );

    // pod-b reuses both checkout-pod and 192.0.2.8:8080, but must never
    // extrapolate backwards into [10, 20) or expose pod-a's details.
    let out_b = run_uid_history(A, &["pod-b", "8", "42"], &data, BUDGET).unwrap();
    assert_eq!(
        out_b,
        json!({
            "scope": 2, "cluster": "east", "namespace": "prod",
            "pod_uid": "pod-b", "from_ms": 8, "until_ms": 42,
            "proven_intervals": [{
                "from_ms": 30, "until_ms": 40,
                "placement_via": "confirmed_binding",
                "pod": "checkout-pod", "pod_ip": POD_IP, "instance": ENDPOINT,
                "node_uid": "node-b", "replica_set_uid": "rs-b", "deployment_uid": "deployment-b",
                "phase": null
            }],
            "unknown_intervals": [
                {"from_ms": 8, "until_ms": 30},
                {"from_ms": 40, "until_ms": 42}
            ]
        })
    );
    assert_partition(&out_b, 8, 42);
    assert_no_details(
        &out_b.to_string(),
        &["pod-a", "node-a", "rs-a", "deployment-a"],
    );

    // Cross-check every millisecond against both real interval indexes.
    let (history, pods) = import_history(A, &data, BUDGET, Some(BUDGET)).unwrap();
    let pods = pods.unwrap();
    let mut directory = ReplicaSeriesDirectory::new(TABLET, SlotRange::new(0, 127).unwrap());
    directory.apply_series_def(series()).unwrap();
    for (uid, out) in [("pod-a", &out_a), ("pod-b", &out_b)] {
        let selection = history
            .select(
                &directory,
                A.scope,
                WM,
                None,
                TimeRange::half_open(8, 42).unwrap(),
                query(Entity::Pod(uid)),
            )
            .unwrap();
        let pod_query = PodQuery {
            owner: A,
            pod_uid: uid,
            max_bytes: BUDGET,
        };
        for item in out["proven_intervals"].as_array().unwrap() {
            let from = item["from_ms"].as_i64().unwrap();
            let until = item["until_ms"].as_i64().unwrap();
            for ms in from..until {
                let path = selection.placement_at(SeriesId(1), ms).unwrap();
                assert_eq!(path.pod_uid, uid);
                assert_eq!(path.node_uid, item["node_uid"].as_str().unwrap());
                assert_eq!(path.instance, item["instance"].as_str().unwrap());
                assert_eq!(
                    pods.at(pod_query, ms).unwrap().unwrap().placement(),
                    Some(path)
                );
            }
        }
        for item in out["unknown_intervals"].as_array().unwrap() {
            let from = item["from_ms"].as_i64().unwrap();
            let until = item["until_ms"].as_i64().unwrap();
            for ms in from..until {
                assert!(selection.placement_at(SeriesId(1), ms).is_none());
                assert!(pods.at(pod_query, ms).unwrap().is_none());
            }
        }
    }
}

#[test]
fn multi_address_port_node_and_phase_changes_on_one_uid_never_double_count_coverage() {
    let base = snapshots().remove(0);
    let make_pod_a = |requested_ms: i64,
                      received_ms: i64,
                      pod_rv: &str,
                      ip: &str,
                      port: u16,
                      phase: &str,
                      node_uid: &str,
                      node_name: &str,
                      node_rv: &str| {
        let mut shot = base.clone();
        shot["requested_ms"] = json!(requested_ms);
        shot["received_ms"] = json!(received_ms);
        shot["objects"][0]["metadata"]["resourceVersion"] = json!(pod_rv);
        shot["objects"][0]["spec"]["nodeName"] = json!(node_name);
        shot["objects"][0]["spec"]["containers"][0]["ports"][0]["containerPort"] = json!(port);
        shot["objects"][0]["status"]["podIP"] = json!(ip);
        shot["objects"][0]["status"]["phase"] = json!(phase);
        shot["objects"][3]["metadata"]["uid"] = json!(node_uid);
        shot["objects"][3]["metadata"]["name"] = json!(node_name);
        shot["objects"][3]["metadata"]["resourceVersion"] = json!(node_rv);
        shot["confirmed_bindings"][0]["target"]["uid"] = json!(node_uid);
        shot["confirmed_bindings"][0]["target"]["name"] = json!(node_name);
        shot
    };

    // Single Pod UID traverses IPv4:8080 on node-a, IPv6:8080 on node-b, and
    // IPv4:9090 on node-c, with gaps between changes. Meanwhile a distinct peer
    // pod-b reuses pod-a's previous IP 192.0.2.8 on [30, 40) on node-d.
    let mut s2 = make_pod_a(
        29,
        30,
        "p-a-2",
        "2001:db8::8",
        8080,
        "Running",
        "node-b",
        "worker-b",
        "n-b",
    );
    let mut s3 = make_pod_a(
        40,
        41,
        "p-a-2",
        "2001:db8::8",
        8080,
        "Running",
        "node-b",
        "worker-b",
        "n-b",
    );
    for shot in [&mut s2, &mut s3] {
        let mut peer_pod = base["objects"][0].clone();
        peer_pod["metadata"]["uid"] = json!("pod-b");
        peer_pod["metadata"]["name"] = json!("checkout-peer");
        peer_pod["metadata"]["resourceVersion"] = json!("p-b");
        peer_pod["metadata"]["ownerReferences"][0]["uid"] = json!("rs-b");
        peer_pod["metadata"]["ownerReferences"][0]["name"] = json!("checkout-peer-rs");
        peer_pod["spec"]["nodeName"] = json!("worker-d");
        peer_pod["status"]["podIP"] = json!(POD_IP);
        peer_pod["status"]["phase"] = json!("Running");

        let mut peer_rs = base["objects"][1].clone();
        peer_rs["metadata"]["uid"] = json!("rs-b");
        peer_rs["metadata"]["name"] = json!("checkout-peer-rs");
        peer_rs["metadata"]["resourceVersion"] = json!("r-b");
        peer_rs["metadata"]["ownerReferences"][0]["uid"] = json!("deployment-b");
        peer_rs["metadata"]["ownerReferences"][0]["name"] = json!("checkout-peer-dep");

        let mut peer_dep = base["objects"][2].clone();
        peer_dep["metadata"]["uid"] = json!("deployment-b");
        peer_dep["metadata"]["name"] = json!("checkout-peer-dep");
        peer_dep["metadata"]["resourceVersion"] = json!("d-b");

        let mut peer_node = base["objects"][3].clone();
        peer_node["metadata"]["uid"] = json!("node-d");
        peer_node["metadata"]["name"] = json!("worker-d");
        peer_node["metadata"]["resourceVersion"] = json!("n-d");

        let mut peer_binding = base["confirmed_bindings"][0].clone();
        peer_binding["metadata"]["uid"] = json!("pod-b");
        peer_binding["metadata"]["name"] = json!("checkout-peer");
        peer_binding["target"]["uid"] = json!("node-d");
        peer_binding["target"]["name"] = json!("worker-d");

        shot["objects"]
            .as_array_mut()
            .unwrap()
            .extend([peer_pod, peer_rs, peer_dep, peer_node]);
        shot["confirmed_bindings"]
            .as_array_mut()
            .unwrap()
            .push(peer_binding);
    }

    let shots = vec![
        make_pod_a(
            9, 10, "p-a-1", POD_IP, 8080, "Pending", "node-a", "worker-a", "n-a",
        ),
        make_pod_a(
            20, 21, "p-a-1", POD_IP, 8080, "Pending", "node-a", "worker-a", "n-a",
        ),
        s2,
        s3,
        make_pod_a(
            49,
            50,
            "p-a-3",
            "192.0.2.9",
            9090,
            "Running",
            "node-c",
            "worker-c",
            "n-c",
        ),
        make_pod_a(
            60,
            61,
            "p-a-3",
            "192.0.2.9",
            9090,
            "Running",
            "node-c",
            "worker-c",
            "n-c",
        ),
    ];

    let out_a = run_shots(A, &["pod-a", "8", "65"], &shots).unwrap();
    assert_eq!(
        out_a,
        json!({
            "scope": 2, "cluster": "east", "namespace": "prod",
            "pod_uid": "pod-a", "from_ms": 8, "until_ms": 65,
            "proven_intervals": [
                {
                    "from_ms": 10, "until_ms": 20,
                    "placement_via": "confirmed_binding",
                    "pod": "checkout-pod", "pod_ip": POD_IP, "instance": ENDPOINT,
                    "node_uid": "node-a", "replica_set_uid": "rs-a",
                    "deployment_uid": "deployment-a", "phase": "Pending"
                },
                {
                    "from_ms": 30, "until_ms": 40,
                    "placement_via": "confirmed_binding",
                    "pod": "checkout-pod", "pod_ip": "2001:db8::8",
                    "instance": "[2001:db8::8]:8080",
                    "node_uid": "node-b", "replica_set_uid": "rs-a",
                    "deployment_uid": "deployment-a", "phase": "Running"
                },
                {
                    "from_ms": 50, "until_ms": 60,
                    "placement_via": "confirmed_binding",
                    "pod": "checkout-pod", "pod_ip": "192.0.2.9",
                    "instance": "192.0.2.9:9090",
                    "node_uid": "node-c", "replica_set_uid": "rs-a",
                    "deployment_uid": "deployment-a", "phase": "Running"
                }
            ],
            "unknown_intervals": [
                {"from_ms": 8, "until_ms": 10},
                {"from_ms": 20, "until_ms": 30},
                {"from_ms": 40, "until_ms": 50},
                {"from_ms": 60, "until_ms": 65}
            ]
        })
    );
    assert_partition(&out_a, 8, 65);
    assert_no_details(
        &out_a.to_string(),
        &["pod-b", "checkout-peer", "node-d", "rs-b", "deployment-b"],
    );

    // Peer pod-b sees only its own proven interval on 192.0.2.8:8080 and never
    // inherits pod-a's earlier ownership of 192.0.2.8 or pod-a's other IPs/nodes.
    let out_b = run_shots(A, &["pod-b", "8", "65"], &shots).unwrap();
    assert_eq!(
        out_b,
        json!({
            "scope": 2, "cluster": "east", "namespace": "prod",
            "pod_uid": "pod-b", "from_ms": 8, "until_ms": 65,
            "proven_intervals": [{
                "from_ms": 30, "until_ms": 40,
                "placement_via": "confirmed_binding",
                "pod": "checkout-peer", "pod_ip": POD_IP, "instance": ENDPOINT,
                "node_uid": "node-d", "replica_set_uid": "rs-b",
                "deployment_uid": "deployment-b", "phase": "Running"
            }],
            "unknown_intervals": [
                {"from_ms": 8, "until_ms": 30},
                {"from_ms": 40, "until_ms": 65}
            ]
        })
    );
    assert_partition(&out_b, 8, 65);
    assert_no_details(
        &out_b.to_string(),
        &[
            "pod-a",
            "checkout-pod",
            "node-a",
            "node-b",
            "node-c",
            "2001:db8::8",
            "192.0.2.9",
            "rs-a",
            "deployment-a",
        ],
    );

    // Cross-check every millisecond for pod-a across all three series against
    // both EntityHistory and PodHistory.
    let data = serde_json::to_vec(&shots).unwrap();
    let (history, pods) = import_history(A, &data, BUDGET, Some(BUDGET)).unwrap();
    let pods = pods.unwrap();
    let mut directory = ReplicaSeriesDirectory::new(TABLET, SlotRange::new(0, 127).unwrap());
    let endpoints = [
        (SeriesId(1), ENDPOINT),
        (SeriesId(2), "[2001:db8::8]:8080"),
        (SeriesId(3), "192.0.2.9:9090"),
    ];
    for (id, ep) in endpoints {
        let mut def = series();
        def.series_id = id;
        for label in &mut def.canonical_labels {
            if label.name == "instance" {
                label.value = ep.into();
            }
        }
        directory.apply_series_def(def).unwrap();
    }
    let selection = history
        .select(
            &directory,
            A.scope,
            WM,
            None,
            TimeRange::half_open(8, 65).unwrap(),
            query(Entity::Pod("pod-a")),
        )
        .unwrap();
    let pod_query = PodQuery {
        owner: A,
        pod_uid: "pod-a",
        max_bytes: BUDGET,
    };
    for ms in 8..65 {
        let mut matches = Vec::new();
        for (id, _) in endpoints {
            if let Some(p) = selection.placement_at(id, ms) {
                matches.push(p);
            }
        }
        assert!(matches.len() <= 1, "double coverage at {ms}");
        let from_pod = pods
            .at(pod_query, ms)
            .unwrap()
            .and_then(PodVersion::placement);
        assert_eq!(matches.first().copied(), from_pod, "mismatch at {ms}");
    }
}

#[test]
fn half_open_boundaries_coalescing_absent_uid_and_huge_window_without_ms_scan() {
    // Exact certified interval [10, 20) -> single proven interval, no unknown.
    let exact = run_uid_history(A, &["pod-a", "10", "20"], SHOTS, BUDGET).unwrap();
    assert_eq!(exact["proven_intervals"].as_array().unwrap().len(), 1);
    assert_eq!(exact["proven_intervals"][0]["from_ms"], 10);
    assert_eq!(exact["proven_intervals"][0]["until_ms"], 20);
    assert_eq!(exact["unknown_intervals"], json!([]));
    assert_partition(&exact, 10, 20);

    // Strictly interior [15, 19) exercises earlier-covering lookup via at().
    let interior = run_uid_history(A, &["pod-a", "15", "19"], SHOTS, BUDGET).unwrap();
    assert_eq!(interior["proven_intervals"].as_array().unwrap().len(), 1);
    assert_eq!(interior["proven_intervals"][0]["from_ms"], 15);
    assert_eq!(interior["proven_intervals"][0]["until_ms"], 19);
    assert_eq!(interior["unknown_intervals"], json!([]));
    assert_partition(&interior, 15, 19);

    // Last certified millisecond [19, 20).
    let tail = run_uid_history(A, &["pod-a", "19", "20"], SHOTS, BUDGET).unwrap();
    assert_eq!(tail["proven_intervals"].as_array().unwrap().len(), 1);
    assert_eq!(tail["proven_intervals"][0]["from_ms"], 19);
    assert_eq!(tail["proven_intervals"][0]["until_ms"], 20);
    assert_eq!(tail["unknown_intervals"], json!([]));

    // Exact gaps and exclusive-end boundaries.
    for (from, until) in [("9", "10"), ("20", "30"), ("30", "40"), ("40", "41")] {
        let gap = run_uid_history(A, &["pod-a", from, until], SHOTS, BUDGET).unwrap();
        assert_eq!(gap["proven_intervals"], json!([]));
        assert_eq!(
            gap["unknown_intervals"],
            json!([{"from_ms": from.parse::<i64>().unwrap(), "until_ms": until.parse::<i64>().unwrap()}])
        );
        assert_no_details(&gap["proven_intervals"].to_string(), &["pod-b", "node-b"]);
    }

    // Clipped across gap [19, 31) for pod-a.
    let across = run_uid_history(A, &["pod-a", "19", "31"], SHOTS, BUDGET).unwrap();
    assert_eq!(across["proven_intervals"].as_array().unwrap().len(), 1);
    assert_eq!(across["proven_intervals"][0]["from_ms"], 19);
    assert_eq!(across["proven_intervals"][0]["until_ms"], 20);
    assert_eq!(
        across["unknown_intervals"],
        json!([{"from_ms": 20, "until_ms": 31}])
    );
    assert_partition(&across, 19, 31);

    // Full i64 range completes immediately without millisecond enumeration.
    let min_s = i64::MIN.to_string();
    let max_s = i64::MAX.to_string();
    let huge = run_uid_history(A, &["pod-a", &min_s, &max_s], SHOTS, BUDGET).unwrap();
    assert_eq!(huge["proven_intervals"].as_array().unwrap().len(), 1);
    assert_eq!(huge["proven_intervals"][0]["from_ms"], 10);
    assert_eq!(huge["proven_intervals"][0]["until_ms"], 20);
    assert_eq!(
        huge["unknown_intervals"],
        json!([
            {"from_ms": i64::MIN, "until_ms": 10},
            {"from_ms": 20, "until_ms": i64::MAX}
        ])
    );
    assert_partition(&huge, i64::MIN, i64::MAX);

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
    let coalesced = run_shots(A, &["pod-a", "10", "30"], &instant_shots).unwrap();
    assert_eq!(coalesced["proven_intervals"].as_array().unwrap().len(), 1);
    assert_eq!(coalesced["proven_intervals"][0]["from_ms"], 10);
    assert_eq!(coalesced["proven_intervals"][0]["until_ms"], 30);
    assert_eq!(coalesced["unknown_intervals"], json!([]));

    let mut gapped_read = instant_shots;
    gapped_read[1]["received_ms"] = json!(21);
    let split = run_shots(A, &["pod-a", "10", "30"], &gapped_read).unwrap();
    let proven_bounds: Vec<_> = split["proven_intervals"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| {
            (
                s["from_ms"].as_i64().unwrap(),
                s["until_ms"].as_i64().unwrap(),
            )
        })
        .collect();
    assert_eq!(proven_bounds, [(10, 20), (21, 30)]);
    assert_eq!(
        split["unknown_intervals"],
        json!([{"from_ms": 20, "until_ms": 21}])
    );
    assert_partition(&split, 10, 30);

    // Aliases and absent UIDs never fall back to Pod name, IP, socket, Node or Deployment.
    for non_uid in [
        "pod-missing",
        "checkout-pod",
        POD_IP,
        ENDPOINT,
        "node-a",
        "deployment-a",
    ] {
        let absent = run_uid_history(A, &[non_uid, "8", "42"], SHOTS, BUDGET).unwrap();
        assert_eq!(absent["proven_intervals"], json!([]));
        assert_eq!(
            absent["unknown_intervals"],
            json!([{"from_ms": 8, "until_ms": 42}])
        );
        assert_no_object_details(&absent["proven_intervals"].to_string());
    }

    // Invalid Pod UIDs, empty/inverted windows and bad arity fail closed.
    for bad_args in [
        &["", "8", "42"][..],
        &["pod a", "8", "42"][..],
        &["pod-a", "10", "10"][..],
        &["pod-a", "20", "10"][..],
        &["pod-a", "not-a-ts", "42"][..],
        &["pod-a", "8", "not-a-ts"][..],
        &["pod-a", "8"][..],
        &["pod-a", "8", "42", "extra"][..],
    ] {
        assert!(
            matches!(parse_err(bad_args), UidHistoryError::InvalidInput(_)),
            "accepted invalid args {bad_args:?}"
        );
    }
}

#[test]
fn wrong_tenant_cluster_namespace_reserved_scope_and_uncertified_evidence_fail_closed() {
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
        let err = run_uid_history(foreign, &["pod-a", "8", "42"], SHOTS, BUDGET).unwrap_err();
        assert_eq!(err, UidHistoryError::Entity(EntityError::ScopeMismatch));
        assert_no_object_details(&err.to_string());
    }

    let no_cluster = EntityScope { cluster: None, ..A };
    let err = run_uid_history(no_cluster, &["pod-a", "8", "42"], SHOTS, BUDGET).unwrap_err();
    assert!(matches!(err, UidHistoryError::InvalidInput(_)));
    assert_no_object_details(&err.to_string());

    let mut mixed_scope = snapshots();
    mixed_scope[2]["scope"] = json!(3);
    let err = run_shots(A, &["pod-a", "8", "42"], &mixed_scope).unwrap_err();
    assert_eq!(err, UidHistoryError::Entity(EntityError::ScopeMismatch));
    assert_no_object_details(&err.to_string());

    let mut mixed_ns = snapshots();
    mixed_ns[3]["objects"][0]["metadata"]["namespace"] = json!("other");
    let err = run_shots(A, &["pod-a", "8", "42"], &mixed_ns).unwrap_err();
    assert_eq!(err, UidHistoryError::Entity(EntityError::ScopeMismatch));
    assert_no_object_details(&err.to_string());

    // Missing or mismatched confirmed_bindings and hostNetwork fail closed.
    for (pointer, value) in [
        ("/confirmed_bindings", json!([])),
        ("/confirmed_bindings/0/target/uid", json!("node-wrong")),
        ("/confirmed_bindings/0/target/uid", json!("")),
        ("/confirmed_bindings/0/metadata/uid", json!("pod-wrong")),
        ("/objects/0/spec/nodeName", json!("other-node")),
    ] {
        let mut shots = snapshots();
        *shots[1].pointer_mut(pointer).unwrap() = value;
        let err = run_shots(A, &["pod-a", "8", "42"], &shots).unwrap_err();
        assert!(
            matches!(err, UidHistoryError::Import(Error::Evidence(_))),
            "unexpected result for {pointer}: {err:?}"
        );
        assert_no_object_details(&err.to_string());
    }
    let mut host_net = snapshots();
    host_net[1]["objects"][0]["spec"]["hostNetwork"] = json!(true);
    let err = run_shots(A, &["pod-a", "8", "42"], &host_net).unwrap_err();
    assert!(matches!(err, UidHistoryError::Import(Error::Evidence(_))));
    assert_no_object_details(&err.to_string());

    // Changed Node resourceVersion leaves [10, 20) uncertified without leaking
    // node-a/rs-a/deployment-a/checkout-pod, while pod-b remains proven.
    let mut changed_node = snapshots();
    changed_node[1]["objects"][3]["metadata"]["resourceVersion"] = json!("n-changed");
    let out_a = run_shots(A, &["pod-a", "8", "42"], &changed_node).unwrap();
    assert_eq!(out_a["proven_intervals"], json!([]));
    assert_eq!(
        out_a["unknown_intervals"],
        json!([{"from_ms": 8, "until_ms": 42}])
    );
    assert_no_details(
        &out_a.to_string(),
        &[
            "node-a",
            "rs-a",
            "deployment-a",
            "checkout-pod",
            POD_IP,
            "pod-b",
            "node-b",
        ],
    );
    let out_b = run_shots(A, &["pod-b", "8", "42"], &changed_node).unwrap();
    assert_eq!(out_b["proven_intervals"].as_array().unwrap().len(), 1);
    assert_eq!(out_b["proven_intervals"][0]["node_uid"], "node-b");

    // Two-snapshot capture with a changed Node resourceVersion certifies no
    // interval at all -> single unknown interval with zero leaked details.
    changed_node.truncate(2);
    let none = run_shots(A, &["pod-a", "8", "42"], &changed_node).unwrap();
    assert_eq!(none["proven_intervals"], json!([]));
    assert_eq!(
        none["unknown_intervals"],
        json!([{"from_ms": 8, "until_ms": 42}])
    );
    assert_no_details(
        &none.to_string(),
        &["node-a", "rs-a", "deployment-a", "checkout-pod", POD_IP],
    );

    // Loopback or IPv4-mapped IPv6 podIP cannot certify a direct Pod address.
    for bad_ip in ["127.0.0.1", "::ffff:192.0.2.8"] {
        let mut bad = snapshots();
        bad[0]["objects"][0]["status"]["podIP"] = json!(bad_ip);
        bad[1]["objects"][0]["status"]["podIP"] = json!(bad_ip);
        let err = run_shots(A, &["pod-a", "8", "42"], &bad).unwrap_err();
        assert_eq!(err, UidHistoryError::Entity(EntityError::InvalidInput));
        assert_no_object_details(&err.to_string());
    }

    // Deletion timestamp on a Node cannot certify or extend an interval.
    let mut deleting_node = snapshots();
    deleting_node[1]["objects"][3]["metadata"]["resourceVersion"] = json!("n-deleting");
    deleting_node[1]["objects"][3]["metadata"]["deletionTimestamp"] = json!("1970-01-01T00:00:01Z");
    let del_a = run_shots(A, &["pod-a", "8", "42"], &deleting_node).unwrap();
    assert_eq!(del_a["proven_intervals"], json!([]));
    assert_eq!(
        del_a["unknown_intervals"],
        json!([{"from_ms": 8, "until_ms": 42}])
    );

    // Concurrent same-podIP collision across distinct Pods (even on different
    // metrics ports) fails closed as AmbiguousHistory without leaking peer details.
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
    let err = run_shots(A, &["pod-a", "8", "25"], &collision).unwrap_err();
    assert_eq!(err, UidHistoryError::Entity(EntityError::AmbiguousHistory));
    assert_no_object_details(&err.to_string());
    let interior_err = run_shots(A, &["pod-a", "15", "19"], &collision).unwrap_err();
    assert_eq!(
        interior_err,
        UidHistoryError::Entity(EntityError::AmbiguousHistory)
    );
    assert_no_object_details(&interior_err.to_string());
}

#[test]
fn enforces_input_index_and_output_budgets() {
    let oversized = vec![b' '; MAX_INPUT_BYTES + 1];
    assert_eq!(
        run_uid_history(A, &["pod-a", "8", "42"], &oversized, BUDGET),
        Err(UidHistoryError::Entity(EntityError::Budget))
    );

    for tiny in [0, 64, 256, 1024, 2048] {
        assert_eq!(
            run_uid_history(A, &["pod-a", "8", "42"], SHOTS, tiny),
            Err(UidHistoryError::Entity(EntityError::Budget))
        );
    }
}
