// SPDX-License-Identifier: Apache-2.0
//! Use native evidence for the host adapter and explicit UIDs only in the oracle.

#[path = "../../../examples/kube_entity_watch/deployment.rs"]
mod adapter;

use super::{
    assert_scans, assert_winners, fixture_with_latency, grant, range, request, ContextError,
    DeploymentGrant, DeploymentGraph, DeploymentQuery, EntityScope, PodPlacement, Pool, ScopeId,
    ABSENT, DAY, EARLY, LATE, LATENCY, METRIC, NODES, OWNER, PAGE,
};
use adapter::{import, with_deployment, Capture, Error};
use hourwing_tablet_contract::series::entity::EntityError;
use serde_json::{json, Value};
use std::collections::BTreeSet;

const HISTORY: usize = 1 << 20;
const RAW: &[u8] = include_bytes!("../../../examples/kube_entity_watch/capture.json");
const POD_A: PodPlacement<'static> = PodPlacement {
    pod_uid: "pod-a",
    replica_set_uid: "rs-a",
    ..EARLY
};
const POD_B: PodPlacement<'static> = PodPlacement {
    pod_uid: "pod-b",
    ..LATE
};

fn segments() -> [Value; 2] {
    let [mut first]: [Value; 1] = serde_json::from_slice(RAW).unwrap();
    first["lists"][2]["items"][0]["metadata"]["uid"] = json!("shared");
    first["lists"][1]["items"][0]["metadata"]["ownerReferences"][0]["uid"] = json!("shared");
    first["requested_ms"] = json!(DAY - 11);
    first["observed_ms"] = json!(DAY - 10);
    // A label update and a bookmark keep the first path across midnight.
    for (i, end) in [DAY - 2, DAY + 1, DAY + 2, DAY + 3].into_iter().enumerate() {
        first["watch"][i]["through_ms"] = json!(end);
        first["watch"][i]["observed_ms"] = json!(end);
    }
    first["watch"][0]["observed_ms"] = json!(DAY - 1);

    // The native delete/add/modify reuses the Pod name, IP and port.
    // Also replace both its controller and worker under their old names.
    let mut fresh = first.clone();
    let change = &mut first["watch"][2];
    for (i, api, kind, uid) in [
        (1, "apps/v1", "ReplicaSet", "rs-b"),
        (3, "v1", "Node", "node-b"),
    ] {
        let mut old = fresh["lists"][i]["items"][0].clone();
        old["apiVersion"] = json!(api);
        old["kind"] = json!(kind);
        let mut new = old.clone();
        new["metadata"]["uid"] = json!(uid);
        new["metadata"]["resourceVersion"] = json!("next");
        change["events"].as_array_mut().unwrap().extend([
            json!({"type": "DELETED", "object": old}),
            json!({"type": "ADDED", "object": new}),
        ]);
        fresh["lists"][i]["items"][0] = new;
    }
    for i in [1, 2] {
        change["events"][i]["object"]["metadata"]["ownerReferences"][0]["uid"] = json!("rs-b");
    }
    change["confirmed_bindings"][0]["target"]["uid"] = json!("node-b");
    // Exact same live versions and Binding after the break. These cannot
    // vouch for the intervening sample at DAY + 3.
    fresh["lists"][0]["items"][0] = change["events"][2]["object"].clone();
    for list in fresh["lists"].as_array_mut().unwrap() {
        list["metadata"]["resourceVersion"] = json!("relisted");
    }
    fresh["confirmed_bindings"] = change["confirmed_bindings"].clone();
    fresh["requested_ms"] = json!(DAY + 4);
    fresh["observed_ms"] = json!(DAY + 4);
    fresh["watch"] = json!([{
        "continuous": true, "through_ms": DAY + 5, "observed_ms": DAY + 5, "events": []
    }]);
    [first, fresh]
}

fn read<R>(
    pool: &Pool,
    input: &[Value],
    authorized_uid: &str,
    q: DeploymentQuery<'_>,
    inspect: impl for<'a> FnOnce(DeploymentGraph<'a>) -> R,
) -> R {
    let nodes = NODES.iter().copied().collect();
    let metrics = BTreeSet::from([METRIC, LATENCY, ABSENT]);
    let policy = DeploymentGrant {
        deployment_uid: authorized_uid,
        ..grant(&nodes, &metrics)
    };
    let capture = Capture {
        bytes: &serde_json::to_vec(input).unwrap(),
        history_bytes: HISTORY,
    };
    with_deployment(pool, policy, PAGE, capture, OWNER, q, inspect).unwrap()
}

#[test]
fn replay_preserves_exact_three_hop_winners_and_gaps_across_midnight() {
    // Both tablets scrape the same socket. Only the Watch supplies ownership.
    let (_root, pool, x, y) = fixture_with_latency(EARLY, false);
    let mut q = request();
    q.budget.max_samples = 7; // Six live winners plus one stale histogram.
    let gaps = read(&pool, &segments(), "shared", q, |graph| {
        assert_eq!(graph.window, q.window);
        assert_eq!(graph.deployment_uid, q.deployment_uid);
        assert_eq!(graph.entities.len(), 7);
        assert_eq!(graph.edges.len(), 12);
        assert_scans(&graph, &[3]);
        assert_winners(&pool, [x, y], &graph, 6, |_, t| match t - DAY {
            -2 | -1 => Some((POD_A, range(DAY - 2, DAY))),
            0 => Some((POD_A, range(DAY, DAY + 1))),
            2 | 4 => Some((POD_B, range(t, t + 1))),
            _ => None,
        });
        graph.history_gaps
    });
    assert_eq!(gaps, [range(DAY + 1, DAY + 2), range(DAY + 3, DAY + 4)]);
}

#[test]
fn disconnect_requires_a_fresh_list_and_binding_even_for_a_reused_name() {
    let (_root, pool, x, y) = fixture_with_latency(EARLY, false);
    let mut input = segments();
    input[0]["watch"][2]["continuous"] = json!(false);
    let mut q = request();
    q.window = range(DAY + 1, DAY + 5);
    read(&pool, &input, "shared", q, |graph| {
        assert_eq!(graph.history_gaps, [range(DAY + 1, DAY + 4)]);
        assert_winners(&pool, [x, y], &graph, 1, |_, t| {
            (t == DAY + 4).then_some((POD_B, range(t, t + 1)))
        });
    });

    // The same confirmed sample is unusable without fresh evidence, or if
    // a new Deployment UID owns the ReplicaSet under the same name.
    let mut unbound = segments();
    unbound[1]["confirmed_bindings"] = json!([]);
    let mut rebuilt = segments();
    rebuilt[1]["lists"][2]["items"][0]["metadata"]["uid"] = json!("rebuilt");
    let rs = &mut rebuilt[1]["lists"][1]["items"][0]["metadata"];
    rs["resourceVersion"] = json!("transferred");
    rs["ownerReferences"][0]["uid"] = json!("rebuilt");
    q.window = range(DAY + 4, DAY + 5);
    for data in [&unbound, &rebuilt] {
        read(&pool, data, "shared", q, |graph| {
            assert_eq!(graph.history_gaps, [q.window]);
            assert_eq!(graph.scans.len(), 4);
            assert!(graph.scans.iter().all(|s| s.empty_read()));
            assert!(graph.entities.is_empty() && graph.edges.is_empty());
        });
    }
    let replacement = DeploymentQuery {
        deployment_uid: "rebuilt",
        ..q
    };
    read(&pool, &rebuilt, "rebuilt", replacement, |graph| {
        let moved = PodPlacement {
            deployment_uid: "rebuilt",
            ..POD_B
        };
        assert!(graph.history_gaps.is_empty());
        assert_winners(&pool, [x, y], &graph, 1, |_, _| Some((moved, q.window)));
    });

    q.metrics = &[ABSENT];
    read(&pool, &input, "shared", q, |graph| {
        assert!(graph.history_gaps.is_empty());
        assert_eq!(graph.scans.len(), 2);
        assert!(graph.scans.iter().all(|s| s.empty_read()));
    });
}

#[test]
fn late_or_unauthorized_failures_never_call_the_consumer() {
    let (_root, pool, _, _) = fixture_with_latency(EARLY, false);
    let nodes = NODES.iter().copied().collect();
    let metrics = BTreeSet::from([METRIC, LATENCY]);
    let policy = grant(&nodes, &metrics);
    let q = request();
    let data = segments();
    let capture = Capture {
        bytes: &serde_json::to_vec(&data).unwrap(),
        history_bytes: HISTORY,
    };
    let reject = |grant: DeploymentGrant<'_>,
                  caller: EntityScope<'_>,
                  input: Capture<'_>,
                  query: DeploymentQuery<'_>| {
        with_deployment(&pool, grant, PAGE, input, caller, query, |_| {
            panic!("partial graph")
        })
        .unwrap_err()
    };
    let forbidden = Error::Context(ContextError::Forbidden);
    let foreign = EntityScope {
        scope: ScopeId(3),
        ..OWNER
    };
    assert_eq!(reject(policy, foreign, capture, q), forbidden);
    let old_only = BTreeSet::from(["node-a"]);
    let limited = DeploymentGrant {
        allowed_nodes: &old_only,
        ..policy
    };
    assert_eq!(reject(limited, OWNER, capture, q), forbidden);
    let extra = DeploymentQuery {
        metrics: &[METRIC, ABSENT],
        ..q
    };
    assert_eq!(reject(policy, OWNER, capture, extra), forbidden);
    let mut short = q;
    short.budget.max_samples = 6; // Fails on the final tablet's last metric.
    assert!(matches!(
        reject(policy, OWNER, capture, short),
        Error::Context(ContextError::Budget(_))
    ));

    let mut foreign = data.clone();
    foreign[1]["scope"] = json!(3);
    let foreign = serde_json::to_vec(&foreign).unwrap();
    let mut invalid = data;
    // Same UID and resourceVersion as the last live Pod but a different IP.
    invalid[1]["lists"][0]["items"][0]["status"]["podIP"] = json!("192.0.2.7");
    let invalid = serde_json::to_vec(&invalid).unwrap();
    // Enough room for the three raw placements, too little to build the index.
    let short = 3 * std::mem::size_of::<PodPlacement<'_>>();
    for (bytes, history_bytes, reason) in [
        (
            capture.bytes,
            short,
            import::Error::Entity(EntityError::Budget),
        ),
        (
            foreign.as_slice(),
            HISTORY,
            import::Error::Entity(EntityError::ScopeMismatch),
        ),
        (
            invalid.as_slice(),
            HISTORY,
            import::Error::Evidence("conflicting LIST evidence"),
        ),
    ] {
        let input = Capture {
            bytes,
            history_bytes,
        };
        assert_eq!(
            import::import_watch(OWNER, bytes, history_bytes)
                .err()
                .as_ref(),
            Some(&reason)
        );
        assert_eq!(reject(policy, OWNER, input, q), Error::Import(reason));
    }
}
