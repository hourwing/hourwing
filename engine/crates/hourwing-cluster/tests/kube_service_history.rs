// SPDX-License-Identifier: Apache-2.0
//! The offline resolver must agree with the product's temporal entity lookup.

#![forbid(unsafe_code)]

#[path = "../examples/kube_service_history/history.rs"]
mod history;
#[path = "../examples/kube_entity_history/import.rs"]
mod pods;

use history::{Budget, Evidence, Membership, Segment, ServiceHistory};
use hourwing_tablet_contract::entity_events::PodHistory;
use hourwing_tablet_contract::series::entity::{Entity, EntityError, EntityQuery, EntityScope};
use hourwing_tablet_contract::{
    Epoch, ReadWatermark, ReplicaSeriesDirectory, ScopeId, SeriesDef, SeriesId, SlotRange,
    TabletId, TabletSeq, TimeRange,
};
use serde_json::{json, Value};
use std::net::SocketAddr;
use std::time::Duration;

const SERVICES: &[u8] = include_bytes!("../examples/kube_service_history/history.json");
const PODS: &[u8] = include_bytes!("../examples/kube_entity_history/snapshots.json");
const DIRECTORY: &[u8] = include_bytes!("../examples/kube_entity_history/directory.json");
const OWNER: EntityScope<'static> = EntityScope {
    scope: ScopeId(2),
    cluster: Some("east"),
    namespace: "prod",
};
const BYTES: usize = 1 << 20;
const VIP: &str = "10.96.0.42:80";

fn frames() -> Vec<Value> {
    serde_json::from_slice(SERVICES).unwrap()
}

fn snapshots() -> Vec<Value> {
    serde_json::from_slice(PODS).unwrap()
}

fn load(frames: &[Value]) -> Result<ServiceHistory<'static>, EntityError> {
    ServiceHistory::import(OWNER, &serde_json::to_vec(frames).unwrap())
}

fn index(shots: &[Value]) -> PodHistory {
    pods::import_history(
        OWNER,
        &serde_json::to_vec(shots).unwrap(),
        BYTES,
        Some(BYTES),
    )
    .unwrap()
    .1
    .unwrap()
}

fn query<'a>(
    history: &'a ServiceHistory<'_>,
    pods: &PodHistory,
    vip: &str,
    from: i64,
    until: i64,
) -> Vec<Segment<'a>> {
    history
        .query(OWNER, pods, vip.parse().unwrap(), from, until, Budget::MAX)
        .unwrap()
}

fn known<'a>(row: &'a Segment<'a>) -> &'a Evidence<'a> {
    let Membership::Known(evidence) = &row.membership else {
        panic!("missing membership at {}", row.from_ms);
    };
    evidence
}

fn unknown(frame: &Value, pods: &PodHistory) {
    let history = load(std::slice::from_ref(frame)).unwrap();
    let rows = query(&history, pods, VIP, 10, 20);
    assert_eq!(
        rows,
        [Segment {
            from_ms: 10,
            until_ms: 20,
            membership: Membership::Unknown
        }]
    );
}

#[test]
fn vip_only_query_agrees_with_real_placement_on_both_sides_of_ip_reuse() {
    let mut late = frames();
    late.reverse();
    late.push(late[0].clone());
    let history = load(&late).unwrap();
    let mut shots = snapshots();
    shots.reverse();
    let pods = index(&shots);
    let rows = query(&history, &pods, VIP, 8, 42);
    let bounds: Vec<_> = rows.iter().map(|r| (r.from_ms, r.until_ms)).collect();
    assert_eq!(bounds, [(8, 10), (10, 20), (20, 30), (30, 40), (40, 42)]);
    assert_eq!(known(&rows[1]).backends[0].pod_uid, "pod-a");
    // ready=false is still declared membership. Even one backend is a set.
    assert_eq!(
        serde_json::to_value(&rows[3]).unwrap(),
        json!({
            "from_ms":30, "until_ms":40, "status":"known",
            "service":"checkout", "service_uid":"service-1", "slice_uids":["slice-1"],
            "inferred_via":"endpoint_slice",
            "backends":[{"pod":"checkout-pod", "pod_uid":"pod-b", "instance":"192.0.2.8:8080"}]
        })
    );
    assert_eq!(
        serde_json::to_value(&rows[2]).unwrap(),
        json!({
            "from_ms":20, "until_ms":30, "status":"unknown"
        })
    );

    // Independent direct endpoint lookup. The VIP resolver itself has no
    // series directory, metric labels or Pod UID from the metric as input.
    let paths = pods::import_snapshots(OWNER, PODS, BYTES).unwrap();
    let export: Value = serde_json::from_slice(DIRECTORY).unwrap();
    let def: SeriesDef = serde_json::from_value(export["series"][0].clone()).unwrap();
    let mut directory = ReplicaSeriesDirectory::new(TabletId(1), SlotRange::new(0, 127).unwrap());
    directory.apply_series_def(def).unwrap();
    let selection = paths
        .select(
            &directory,
            OWNER.scope,
            ReadWatermark::new(Epoch::FIRST, TabletSeq::FIRST),
            None,
            TimeRange::half_open(8, 42).unwrap(),
            EntityQuery {
                entity: Entity::Instance("192.0.2.8:8080"),
                metric: "http_requests_total",
                labels: &[],
                max_bytes: BYTES,
            },
        )
        .unwrap();
    for row in &rows {
        for ms in row.from_ms..row.until_ms {
            let path = selection.placement_at(SeriesId(1), ms);
            match &row.membership {
                Membership::Unknown => assert!(path.is_none()),
                Membership::Known(set) => {
                    let path = path.unwrap();
                    assert_eq!(path.owner, OWNER);
                    assert_eq!(set.backends.len(), 1);
                    assert_eq!(set.backends[0].pod_uid, path.pod_uid);
                    assert_eq!(set.backends[0].pod, path.pod);
                    assert_eq!(set.backends[0].instance.to_string(), path.instance);
                }
            }
        }
    }
}

// A second real controller path with its own binding, sharing the ReplicaSet.
fn two_pods(ip: &str, port: u16) -> PodHistory {
    let mut shots = snapshots();
    shots.truncate(2);
    for shot in &mut shots {
        let mut other = shot["objects"][0].clone();
        other["metadata"]["name"] = json!("peer");
        other["metadata"]["uid"] = json!("pod-c");
        other["metadata"]["resourceVersion"] = json!("peer-rv");
        other["status"]["podIP"] = json!(ip);
        other["spec"]["containers"][0]["ports"][0]["containerPort"] = json!(port);
        shot["objects"].as_array_mut().unwrap().push(other);
        let mut binding = shot["confirmed_bindings"][0].clone();
        binding["metadata"]["uid"] = json!("pod-c");
        binding["metadata"]["name"] = json!("peer");
        shot["confirmed_bindings"]
            .as_array_mut()
            .unwrap()
            .push(binding);
    }
    index(&shots)
}

fn peer(ip: &str) -> Value {
    let mut slice = frames()[0]["endpoint_slices"][0].clone();
    slice["metadata"]["name"] = json!("checkout-peer");
    slice["metadata"]["uid"] = json!("slice-2");
    let endpoint = &mut slice["endpoints"][0];
    endpoint["addresses"] = json!([ip]);
    endpoint["targetRef"]["uid"] = json!("pod-c");
    endpoint["targetRef"]["name"] = json!("peer");
    endpoint["conditions"]["ready"] = json!(false);
    slice
}

#[test]
fn rolling_sets_clip_to_both_clocks_and_deduplicate_overlapping_slices() {
    let pods = two_pods("192.0.2.9", 8080);
    let mut before = frames().remove(0);
    before["services"][0]["spec"]["ports"][0]["targetPort"] = json!("metrics");
    before["until_ms"] = json!(13);
    let mut during = before.clone();
    during["from_ms"] = json!(13);
    during["until_ms"] = json!(16);
    let mut after = during.clone();
    after["from_ms"] = json!(16);
    after["until_ms"] = json!(24);
    let mut other = peer("192.0.2.9");
    after["endpoint_slices"] = json!([other]);
    let duplicate = before["endpoint_slices"][0]["endpoints"][0].clone();
    other["endpoints"].as_array_mut().unwrap().push(duplicate);
    other["metadata"]["resourceVersion"] = json!("during");
    during["endpoint_slices"]
        .as_array_mut()
        .unwrap()
        .push(other);
    let mut replay = during.clone();
    replay["endpoint_slices"].as_array_mut().unwrap().reverse();
    let history = load(&[after, during, before, replay]).unwrap();
    let rows = query(&history, &pods, VIP, 12, 21);
    assert_eq!(rows.len(), 4);
    let sets: Vec<_> = rows[..3]
        .iter()
        .map(|row| {
            (
                row.from_ms,
                row.until_ms,
                known(row)
                    .backends
                    .iter()
                    .map(|p| p.pod_uid)
                    .collect::<Vec<_>>(),
            )
        })
        .collect();
    assert_eq!(
        sets,
        [
            (12, 13, vec!["pod-a"]),
            (13, 16, vec!["pod-a", "pod-c"]),
            (16, 20, vec!["pod-c"])
        ]
    );
    assert_eq!(known(&rows[1]).slice_uids, ["slice-1", "slice-2"]);
    assert_eq!(rows[3].membership, Membership::Unknown);
}

#[test]
fn dual_stack_matches_only_the_requested_family_and_confirmed_socket() {
    let pods = two_pods("2001:db8::9", 8080);
    let mut frame = frames().remove(0);
    let mut v6 = peer("2001:db8::9");
    v6["addressType"] = json!("IPv6");
    frame["endpoint_slices"].as_array_mut().unwrap().push(v6);
    let history = load(std::slice::from_ref(&frame)).unwrap();
    for (vip, uid, socket) in [
        (VIP, "pod-a", "192.0.2.8:8080"),
        ("[fd00::42]:80", "pod-c", "[2001:db8::9]:8080"),
    ] {
        let result = query(&history, &pods, vip, 11, 12);
        let set = known(&result[0]);
        assert_eq!(set.backends.len(), 1);
        assert_eq!(set.backends[0].pod_uid, uid);
        assert_eq!(set.backends[0].instance.to_string(), socket);
    }
    frame["endpoint_slices"][1]["addressType"] = json!("IPv4");
    assert!(matches!(load(&[frame]), Err(EntityError::InvalidInput)));
}

#[test]
fn gaps_remain_unknown_after_late_pod_reads_and_stale_targets_do_not_follow_the_ip() {
    let mut frame = frames().remove(0);
    frame["until_ms"] = json!(42);
    let history = load(&[frame]).unwrap();
    let mut shots = snapshots();
    let stale = query(&history, &index(&shots), VIP, 11, 38);
    assert_eq!(stale.len(), 2);
    assert_eq!(stale[0].until_ms, 20);
    assert_eq!(stale[1].membership, Membership::Unknown);

    // Late evidence can establish another disjoint interval for the same
    // Pod, but it may not bridge the missing snapshot in the middle.
    for i in [3, 4] {
        shots[i]["objects"] = shots[0]["objects"].clone();
        shots[i]["confirmed_bindings"] = shots[0]["confirmed_bindings"].clone();
    }
    shots.swap(0, 4);
    let rows = query(&history, &index(&shots), VIP, 11, 38);
    assert_eq!(rows.len(), 3);
    assert_eq!(
        rows[1],
        Segment {
            from_ms: 20,
            until_ms: 30,
            membership: Membership::Unknown
        }
    );
    assert_eq!(known(&rows[2]).backends[0].pod_uid, "pod-a");
    assert_eq!(rows[2].until_ms, 38);
}

#[test]
fn a_continuous_pod_cannot_bridge_missing_service_history_or_supply_another_vip() {
    let pods = index(&snapshots());
    let mut left = frames().remove(0);
    let mut unrelated = left["services"][0].clone();
    unrelated["metadata"]["uid"] = json!("other-uid");
    unrelated["metadata"]["name"] = json!("other");
    unrelated["spec"]["clusterIP"] = json!("10.96.0.43");
    unrelated["spec"]["clusterIPs"] = json!(["10.96.0.43", "fd00::43"]);
    left["services"].as_array_mut().unwrap().push(unrelated);
    left["until_ms"] = json!(14);
    let mut right = left.clone();
    right["from_ms"] = json!(16);
    right["until_ms"] = json!(20);
    let history = load(&[right, left]).unwrap();
    let rows = query(&history, &pods, VIP, 10, 20);
    assert_eq!(rows.len(), 3);
    assert_eq!(known(&rows[0]), known(&rows[2]));
    assert_eq!(
        rows[1],
        Segment {
            from_ms: 14,
            until_ms: 16,
            membership: Membership::Unknown
        }
    );
    assert_eq!(
        query(&history, &pods, "10.96.0.43:80", 10, 20)[0].membership,
        Membership::Unknown
    );
    let missing = PodHistory::build(OWNER, &[], BYTES).unwrap();
    assert_eq!(
        query(&history, &missing, VIP, 10, 20)[0].membership,
        Membership::Unknown
    );
}

#[test]
fn a_recreated_service_requires_its_own_owner_reference_even_with_the_same_vip() {
    let pods = index(&snapshots());
    let mut export = frames();
    export[1]["services"][0]["metadata"]["uid"] = json!("service-2");
    let stale = load(&export).unwrap();
    let rows = query(&stale, &pods, VIP, 10, 40);
    assert_eq!(rows.len(), 2);
    assert_eq!(known(&rows[0]).service_uid, "service-1");
    assert_eq!(rows[1].membership, Membership::Unknown);

    let m = &mut export[1]["endpoint_slices"][0]["metadata"];
    m["uid"] = json!("slice-new");
    m["ownerReferences"][0]["uid"] = json!("service-2");
    let current = load(&export).unwrap();
    let rows = query(&current, &pods, VIP, 30, 40);
    assert_eq!(known(&rows[0]).service_uid, "service-2");
    assert_eq!(known(&rows[0]).backends[0].pod_uid, "pod-b");
}

#[test]
fn unsupported_or_incomplete_evidence_never_gives_a_partial_set() {
    let pods = two_pods("192.0.2.9", 8080);
    let mut frame = frames().remove(0);
    frame["endpoint_slices"]
        .as_array_mut()
        .unwrap()
        .push(peer("192.0.2.9"));
    for (pointer, bad) in [
        ("/metadata/ownerReferences", json!([])),
        ("/metadata/ownerReferences/0/uid", json!("old-service")),
        ("/metadata/ownerReferences/0/controller", json!(false)),
        ("/metadata/ownerReferences/0/kind", json!("ReplicaSet")),
        ("/metadata/ownerReferences/0/name", json!("other")),
        (
            "/metadata/labels/kubernetes.io~1service-name",
            json!("other"),
        ),
        ("/endpoints/0/targetRef", Value::Null),
        ("/endpoints/0/targetRef/uid", json!("foreign-uid")),
        ("/endpoints/0/targetRef/name", json!("checkout-pod")),
        ("/endpoints/0/targetRef/kind", json!("Node")),
        ("/endpoints/0/targetRef/namespace", Value::Null),
        ("/endpoints/0/addresses", json!(["192.0.2.8"])),
        ("/endpoints/0/addresses", json!(["192.0.2.9", "192.0.2.10"])),
        ("/ports/0/name", json!("metrics")),
        ("/ports/0/protocol", json!("UDP")),
        ("/ports/0/port", json!(8081)),
        ("/ports/0/port", Value::Null),
    ] {
        let mut bad_frame = frame.clone();
        *bad_frame["endpoint_slices"][1]
            .pointer_mut(pointer)
            .unwrap() = bad;
        unknown(&bad_frame, &pods);
    }
    let mut conflict = frame.clone();
    conflict["endpoint_slices"][1]["endpoints"][0]["targetRef"]["uid"] = json!("pod-a");
    unknown(&conflict, &pods);
    for (field, bad) in [
        ("targetPort", json!("unobserved-name")),
        ("targetPort", json!(8081)),
        ("protocol", json!("UDP")),
    ] {
        let mut bad_frame = frame.clone();
        bad_frame["services"][0]["spec"]["ports"][0][field] = bad;
        unknown(&bad_frame, &pods);
    }
    let history = load(&[frame]).unwrap();
    for vip in ["10.96.0.42:81", "10.96.0.43:80", "[fd00::42]:80"] {
        assert_eq!(
            query(&history, &pods, vip, 10, 20)[0].membership,
            Membership::Unknown
        );
    }
}

#[test]
fn a_second_port_cannot_disambiguate_two_concurrent_claims_to_one_pod_ip() {
    let pods = two_pods("192.0.2.8", 8081);
    let mut frame = frames().remove(0);
    frame["services"][0]["spec"]["ports"][0]["targetPort"] = json!("metrics");
    let mut other = peer("192.0.2.8");
    other["ports"][0]["port"] = json!(8081);
    frame["endpoint_slices"].as_array_mut().unwrap().push(other);
    unknown(&frame, &pods);
}

#[test]
fn no_slices_are_unknown_but_a_witnessed_empty_slice_is_empty() {
    let pods = index(&snapshots());
    let mut frame = frames().remove(0);
    frame["endpoint_slices"][0]["endpoints"] = json!([]);
    let history = load(std::slice::from_ref(&frame)).unwrap();
    let rows = query(&history, &pods, VIP, 9, 22);
    assert!(known(&rows[0]).backends.is_empty());
    frame["endpoint_slices"] = json!([]);
    unknown(&frame, &pods);
    let empty = load(&[]).unwrap();
    assert_eq!(
        query(&empty, &pods, VIP, i64::MIN, i64::MAX),
        [Segment {
            from_ms: i64::MIN,
            until_ms: i64::MAX,
            membership: Membership::Unknown
        }]
    );
}

#[test]
fn ambiguous_or_unattested_imports_fail_without_last_writer_wins() {
    let mut export = frames();
    export[1]["from_ms"] = json!(21);
    assert!(matches!(load(&export), Err(EntityError::AmbiguousHistory)));
    let mut export = frames();
    export[1]["endpoint_slices"][0]["metadata"]["resourceVersion"] = json!("z");
    assert!(matches!(load(&export), Err(EntityError::AmbiguousHistory)));
    let mut collision = frames().remove(0);
    collision["endpoint_slices"][0]["endpoints"][0]["targetRef"]["uid"] = json!("service-1");
    assert!(matches!(
        load(&[collision]),
        Err(EntityError::AmbiguousHistory)
    ));
    let mut frame = frames().remove(0);
    let mut alias = frame["services"][0].clone();
    alias["metadata"]["name"] = json!("other");
    alias["metadata"]["uid"] = json!("other-uid");
    frame["services"].as_array_mut().unwrap().push(alias);
    assert!(matches!(load(&[frame]), Err(EntityError::AmbiguousHistory)));
    for (pointer, bad) in [
        ("/complete_for_interval", json!(false)),
        ("/until_ms", json!(9)),
        ("/services/0/apiVersion", json!("apps/v1")),
        ("/services/0/metadata/uid", json!("")),
        ("/services/0/spec/clusterIP", json!("None")),
        ("/services/0/spec/ipFamilies/1", json!("IPv4")),
        (
            "/endpoint_slices/0/apiVersion",
            json!("discovery.k8s.io/v1beta1"),
        ),
        ("/endpoint_slices/0/metadata/resourceVersion", json!("")),
    ] {
        let mut frame = frames().remove(0);
        *frame.pointer_mut(pointer).unwrap() = bad;
        assert!(matches!(load(&[frame]), Err(EntityError::InvalidInput)));
    }
}

#[test]
fn authorization_is_checked_at_import_lookup_and_each_pod_hop() {
    let history = load(&frames()).unwrap();
    let pods = index(&snapshots());
    let vip: SocketAddr = VIP.parse().unwrap();
    for owner in [
        EntityScope {
            scope: ScopeId(7),
            ..OWNER
        },
        EntityScope {
            cluster: Some("west"),
            ..OWNER
        },
        EntityScope {
            namespace: "elsewhere",
            ..OWNER
        },
    ] {
        assert!(matches!(
            ServiceHistory::import(owner, SERVICES),
            Err(EntityError::ScopeMismatch)
        ));
        assert_eq!(
            history.query(owner, &pods, vip, 10, 20, Budget::MAX),
            Err(EntityError::ScopeMismatch)
        );
        let foreign = PodHistory::build(owner, &[], BYTES).unwrap();
        assert_eq!(
            history.query(OWNER, &foreign, vip, 10, 20, Budget::MAX),
            Err(EntityError::ScopeMismatch)
        );
    }
    for pointer in [
        "/services/0/metadata/namespace",
        "/endpoint_slices/0/metadata/namespace",
        "/endpoint_slices/0/endpoints/0/targetRef/namespace",
    ] {
        let mut frame = frames().remove(0);
        *frame.pointer_mut(pointer).unwrap() = json!("outside");
        assert!(matches!(load(&[frame]), Err(EntityError::ScopeMismatch)));
    }
}

#[test]
fn budgets_abort_the_whole_query_including_after_valid_prefixes() {
    let mut export = frames();
    export[0]["endpoint_slices"]
        .as_array_mut()
        .unwrap()
        .push(peer("192.0.2.9"));
    let pods = two_pods("192.0.2.9", 8080);
    let history = load(&export).unwrap();
    let vip = VIP.parse().unwrap();
    for budget in [
        Budget {
            max_fanout: 1,
            ..Budget::MAX
        },
        Budget {
            lookup_bytes: 1,
            ..Budget::MAX
        },
        Budget {
            max_items: 1,
            ..Budget::MAX
        },
        Budget {
            timeout: Duration::ZERO,
            ..Budget::MAX
        },
    ] {
        assert_eq!(
            history.query(OWNER, &pods, vip, 8, 42, budget),
            Err(EntityError::Budget)
        );
    }
    let pods = index(&snapshots());
    let history = load(&frames()).unwrap();
    let budget = Budget {
        max_items: 16,
        ..Budget::MAX
    };
    assert!(history.query(OWNER, &pods, vip, 10, 20, budget).is_ok());
    assert_eq!(
        history.query(OWNER, &pods, vip, 10, 40, budget),
        Err(EntityError::Budget)
    );
    assert_eq!(
        history.query(OWNER, &pods, vip, 20, 20, Budget::MAX),
        Err(EntityError::InvalidInput)
    );
    assert!(matches!(
        ServiceHistory::import(OWNER, &vec![0; history::MAX_INPUT_BYTES + 1]),
        Err(EntityError::Budget)
    ));
}
