// SPDX-License-Identifier: Apache-2.0
//! Keep real committed points even inside the holes in the Watch evidence.

#[path = "watch/expiry.rs"]
mod expiry;

use super::demo::links::watch::{Export, Limits, Source};
use super::demo::links::FlowGrant;
use super::*;

const SERVICE_WATCH: &[u8] = include_bytes!("../../examples/kube_service_watch/capture.json");
const POD_WATCH: &[u8] = include_bytes!("../../examples/kube_entity_watch/capture.json");
const FLOW: FlowGrant<'static> = FlowGrant {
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

fn replay(services: &[Value], pods: &[Value]) -> Capture<'static> {
    Capture::import_watch(
        export(&serde_json::to_vec(services).unwrap()),
        export(&serde_json::to_vec(pods).unwrap()),
        Limits::MAX,
    )
    .unwrap()
}

fn auth() -> Grant<'static> {
    Grant {
        generations: BTreeMap::from([
            ("svc-a", BTreeSet::from(["pod-a"])),
            ("svc-b", BTreeSet::from(["pod-b"])),
        ]),
        ..grant().unwrap()
    }
}

fn event(at: i64, service: &str, pod: &str) -> Value {
    json!({
        "scope":2, "cluster":"east", "namespace":"prod", "source":FLOW.source,
        "event_id":format!("pair-{at}"), "at_ms":at, "protocol":"TCP",
        "caller":{"pod_uid":pod, "instance":"192.0.2.8:8080"},
        "service":{"vip":"10.96.0.42:80", "service_uid":service},
        "backend":{"pod_uid":pod, "instance":"192.0.2.8:8080"}
    })
}

fn input(row: &Value) -> Vec<u8> {
    serde_json::to_vec(&[row]).unwrap()
}

fn populate(pool: &mut Pool) -> SeriesId {
    // No UID on this series. Its name and instance survive both recreations.
    let def = define(pool, OWNER.scope, &[]);
    let id = def.series_id;
    let rows: Vec<_> = (8..42).map(|ms| (id, ms, ms as f64)).collect();
    commit(pool, vec![def], &rows);
    id
}

fn assert_coverage(
    capture: &Capture<'_>,
    pool: &Pool,
    id: SeriesId,
    service: &str,
    pod: &str,
    accepted: &[(i64, i64)],
) {
    let links = capture.register(&[LOGS]).unwrap();
    let grant = auth();
    for at in 8..42 {
        let bytes = input(&event(at, service, pod));
        let result = links.resolve_observed(&grant, FLOW, pool, &bytes, Signals::Logs, MAX);
        if !accepted.iter().any(|&(lo, hi)| (lo..hi).contains(&at)) {
            assert_eq!(result, Err(LinkError::Unknown), "{service}/{pod} at {at}");
            continue;
        }
        let plan = result.unwrap();
        assert!(plan.gaps.is_empty());
        assert_eq!(plan.watermark.committed_seq, TabletSeq::FIRST);
        let [condition] = plan.conditions.as_slice() else {
            panic!("expected just the observed backend at {at}");
        };
        let link = condition.link;
        assert_eq!(condition.inferred_via, "observed_via_service");
        assert_eq!((condition.service_uid, link.pod_uid), (service, pod));
        assert_eq!((link.owner, link.binding), (OWNER, LOGS));
        assert_eq!(link.window, range(at, at + 1));
        assert_eq!(link.confirmed_by.timestamp_ms, at);
        assert_eq!(link.confirmed_by.series_id, id);
    }
}

#[test]
fn same_vip_and_pod_socket_require_both_current_uids_and_the_original_millisecond() {
    let capture =
        Capture::import_watch(export(SERVICE_WATCH), export(POD_WATCH), Limits::MAX).unwrap();
    let (_root, mut pool) = setup();
    let id = populate(&mut pool);
    // A label revision loses the first Pod interval. Later, an empty
    // Slice cannot supply a backend even while the new Pod still exists.
    assert_coverage(&capture, &pool, id, "svc-a", "pod-a", &[(16, 20)]);
    assert_coverage(&capture, &pool, id, "svc-b", "pod-b", &[(30, 33)]);
    let links = capture.register(&[LOGS]).unwrap();
    let grant = auth();
    let read = |g: &Grant<'_>, row: &Value| {
        links.resolve_observed(g, FLOW, &pool, &input(row), Signals::Logs, MAX)
    };
    let current = event(30, "svc-b", "pod-b");
    for (path, uid) in [
        ("/service/service_uid", "svc-a"),
        ("/caller/pod_uid", "pod-a"),
        ("/backend/pod_uid", "pod-a"),
    ] {
        let mut stale = current.clone();
        *stale.pointer_mut(path).unwrap() = json!(uid);
        assert_eq!(read(&grant, &stale), Err(LinkError::Unknown));
    }
    let mut swapped = auth();
    swapped.generations = BTreeMap::from([
        ("svc-a", BTreeSet::from(["pod-b"])),
        ("svc-b", BTreeSet::from(["pod-a"])),
    ]);
    assert_eq!(read(&swapped, &current), Err(LinkError::Forbidden));

    // The same capture still supports the candidate API. Two reads share
    // one budget, including the late generation. No successful prefix.
    let candidates = |budget| links.resolve(&grant, &pool, 8, 42, Signals::Logs, budget);
    let exact = Budget {
        max_queries: 2,
        links: LinkBudget {
            max_samples: 8,
            max_links: 2,
            ..MAX.links
        },
        ..MAX
    };
    let plan = candidates(exact).unwrap();
    let windows: Vec<_> = plan.conditions.iter().map(|c| c.link.window).collect();
    assert_eq!(windows, [range(16, 20), range(30, 33)]);
    for low in [
        Budget {
            max_queries: 1,
            ..exact
        },
        Budget {
            links: LinkBudget {
                max_samples: 7,
                ..exact.links
            },
            ..exact
        },
        Budget {
            links: LinkBudget {
                max_links: 1,
                ..exact.links
            },
            ..exact
        },
    ] {
        assert_eq!(candidates(low), Err(LinkError::Budget));
    }
}

#[test]
fn agreeing_aliases_cannot_mask_a_conflicting_watch_witness() {
    let capture =
        Capture::import_watch(export(SERVICE_WATCH), export(POD_WATCH), Limits::MAX).unwrap();
    let links = capture.register(&[LOGS]).unwrap();
    let grant = auth();
    let (_root, mut pool) = setup();
    // Both Pod generations are bound to node-a in this Watch.
    let aliases = [
        ("k8s.node.uid", "node-a"),
        ("k8s_node_uid", "node-a"),
        ("k8s.namespace.name", "prod"),
        ("k8s_namespace_name", "prod"),
    ];
    let good = define(&mut pool, OWNER.scope, &aliases);
    let id = good.series_id;
    let mut defs = vec![good];
    let mut rows = vec![(id, 30, 1.0)];
    for (ms, i) in (16..).zip(0..aliases.len()) {
        let mut conflicting = aliases;
        conflicting[i].1 = "wrong";
        let bad = define(&mut pool, OWNER.scope, &conflicting);
        rows.push((bad.series_id, ms, 1.0));
        defs.push(bad);
    }
    commit(&mut pool, defs, &rows);
    let read =
        |row: &Value| links.resolve_observed(&grant, FLOW, &pool, &input(row), Signals::Logs, MAX);
    let mut single = event(30, "svc-b", "pod-b");
    let plan = read(&single).unwrap();
    assert_eq!(plan.conditions.len(), 1);
    assert_eq!(plan.conditions[0].link.confirmed_by.series_id, id);
    // Even a sole candidate with a matching sample cannot turn a VIP into a pair.
    single["backend"] = Value::Null;
    assert_eq!(read(&single), Err(LinkError::Unknown));
    for (ms, (key, _)) in (16..).zip(aliases) {
        assert_eq!(
            read(&event(ms, "svc-a", "pod-a")),
            Err(LinkError::Forbidden),
            "{key} at {ms}"
        );
    }
}

fn cut(end: i64) -> Value {
    json!({"continuous":true, "through_ms":end, "observed_ms":end+1, "events":[]})
}

fn pair(end: i64) -> Value {
    json!({"services":cut(end), "endpoint_slices":cut(end)})
}

#[test]
fn staggered_disconnects_ignore_later_cuts_until_each_side_relists_with_fresh_evidence() {
    let (_root, mut pool) = setup();
    let id = populate(&mut pool);
    let mut pods = [first(POD_WATCH), first(POD_WATCH)];
    pods[0]["watch"] = json!([cut(24), cut(26), cut(28)]);
    pods[0]["watch"][1]["continuous"] = json!(false);
    pods[1]["requested_ms"] = json!(30);
    pods[1]["observed_ms"] = json!(31);
    pods[1]["watch"] = json!([cut(40)]);
    for stream in ["services", "endpoint_slices"] {
        let mut services = [first(SERVICE_WATCH), first(SERVICE_WATCH)];
        services[0]["watch"] = json!([pair(14), pair(16), pair(18)]);
        services[0]["watch"][1][stream]["continuous"] = json!(false);
        services[1]["requested_ms"] = json!(20);
        services[1]["observed_ms"] = json!(21);
        services[1]["watch"] = json!([pair(38)]);
        let check = |pod_lists: &[Value], expected: &[(i64, i64)]| {
            let capture = replay(&services, pod_lists);
            assert_coverage(&capture, &pool, id, "svc-a", "pod-a", expected);
        };
        check(&pods, &[(10, 14), (21, 24), (31, 38)]);
        let mut missing = pods.clone();
        missing[1]["confirmed_bindings"] = json!([]);
        check(&missing, &[(10, 14), (21, 24)]);
    }
}

#[test]
fn a_list_alone_on_either_side_cannot_certify_a_single_millisecond() {
    let (_root, mut pool) = setup();
    let id = populate(&mut pool);
    let mut services = first(SERVICE_WATCH);
    let mut pods = first(POD_WATCH);
    services["watch"] = json!([pair(40)]);
    pods["watch"] = json!([cut(40)]);
    for missing in ["services", "pods"] {
        let mut s = services.clone();
        let mut p = pods.clone();
        let list = if missing == "services" {
            &mut s
        } else {
            &mut p
        };
        list["watch"] = json!([]);
        let capture = replay(&[s], &[p]);
        assert_coverage(&capture, &pool, id, "svc-a", "pod-a", &[]);
    }
}

#[test]
fn relisting_a_retired_uid_rejects_even_an_otherwise_good_prefix() {
    let resurrect = |bytes: &[u8]| {
        let mut segments: Vec<Value> = serde_json::from_slice(bytes).unwrap();
        let mut old = segments[0].clone();
        old["requested_ms"] = json!(43);
        old["observed_ms"] = json!(44);
        old["watch"] = json!([]);
        segments.push(old);
        serde_json::to_vec(&segments).unwrap()
    };
    let services = export(SERVICE_WATCH);
    let pods = export(POD_WATCH);
    let old_service = resurrect(SERVICE_WATCH);
    let old_pod = resurrect(POD_WATCH);
    assert_eq!(
        Capture::import_watch(export(&old_service), pods, Limits::MAX).err(),
        Some(LinkError::Unknown)
    );
    assert_eq!(
        Capture::import_watch(services, export(&old_pod), Limits::MAX).err(),
        Some(LinkError::InvalidInput)
    );
}

#[test]
fn unchanged_final_inventory_cannot_hide_a_transient_or_replace_a_progress_bound() {
    let (_root, mut pool) = setup();
    let id = populate(&mut pool);
    for stream in ["services", "endpoint_slices", "pods"] {
        let mut services = first(SERVICE_WATCH);
        let mut pods = first(POD_WATCH);
        services["watch"] = json!([pair(13), pair(17), pair(22)]);
        pods["watch"] = json!([cut(13), cut(17), cut(22)]);
        let (mut object, api, kind) = match stream {
            "pods" => (pods["lists"][0]["items"][0].clone(), "v1", "Pod"),
            "services" => (
                services[stream]["list"]["items"][0].clone(),
                "v1",
                "Service",
            ),
            _ => (
                services[stream]["list"]["items"][0].clone(),
                "discovery.k8s.io/v1",
                "EndpointSlice",
            ),
        };
        object["apiVersion"] = json!(api);
        object["kind"] = json!(kind);
        let events = if stream == "services" {
            let mut moved = object.clone();
            moved["spec"]["ports"][0]["port"] = json!(81);
            moved["metadata"]["resourceVersion"] = json!("changed");
            object["metadata"]["resourceVersion"] = json!("reverted");
            json!([{"type":"MODIFIED","object":moved}, {"type":"MODIFIED","object":object}])
        } else {
            object["metadata"]["name"] = json!("temporary");
            object["metadata"]["uid"] = json!("temporary-uid");
            json!([{"type":"ADDED","object":object}, {"type":"DELETED","object":object}])
        };
        for (key, value, expected) in [
            ("events", events, vec![(10, 13), (18, 22)]),
            ("through_ms", Value::Null, vec![(10, 13)]),
        ] {
            let mut s = services.clone();
            let mut p = pods.clone();
            if stream == "pods" {
                p["watch"][1][key] = value;
            } else {
                s["watch"][1][stream][key] = value;
            }
            let capture = replay(&[s], &[p]);
            assert_coverage(&capture, &pool, id, "svc-a", "pod-a", &expected);
        }
    }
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
    let mut peer = pods["lists"][0]["items"][0].clone();
    let mut binding = pods["confirmed_bindings"][0].clone();
    for object in [&mut peer, &mut binding] {
        object["metadata"]["name"] = json!("peer");
        object["metadata"]["uid"] = json!("pod-c");
    }
    peer["status"]["podIP"] = json!("192.0.2.9");
    pods["lists"][0]["items"].as_array_mut().unwrap().push(peer);
    pods["confirmed_bindings"]
        .as_array_mut()
        .unwrap()
        .push(binding);
    (services, pods)
}

#[test]
fn one_attested_pair_selects_only_its_backend_and_never_falls_back_to_candidates() {
    let (services, mut pods) = two_candidates();
    let capture = replay(std::slice::from_ref(&services), std::slice::from_ref(&pods));
    let links = capture.register(&[LOGS, TRACES]).unwrap();
    let (_root, mut pool) = setup();
    let peer = [("pod", "peer"), ("instance", "192.0.2.9:8080")];
    let caller = define(&mut pool, OWNER.scope, &[]);
    let backend = define(&mut pool, OWNER.scope, &peer);
    let (a, c) = (caller.series_id, backend.series_id);
    commit(
        &mut pool,
        vec![caller, backend],
        &[(a, 15, 2.0), (c, 16, 3.0)],
    );
    // The local series exists, but only another scope has a point for C at 14.
    let foreign = define(&mut pool, ScopeId(3), &peer);
    let other = foreign.series_id;
    commit(&mut pool, vec![foreign], &[(other, 14, 1.0)]);
    let mut wide = auth();
    wide.generations.get_mut("svc-a").unwrap().insert("pod-c");
    let mut row = event(14, "svc-a", "pod-a");
    row["backend"] = json!({"pod_uid":"pod-c", "instance":"192.0.2.9:8080"});
    let candidates = links
        .resolve(&wide, &pool, 14, 15, Signals::Logs, MAX)
        .unwrap();
    assert!(candidates.conditions.is_empty());
    assert_eq!(
        links.resolve_observed(&wide, FLOW, &pool, &input(&row), Signals::Both, MAX),
        Err(LinkError::Unknown)
    );

    commit(&mut pool, vec![], &[(a, 14, 1.0), (c, 14, 0.0)]);
    let members = links
        .resolve(&wide, &pool, 14, 15, Signals::Logs, MAX)
        .unwrap();
    let candidates: Vec<_> = members
        .conditions
        .iter()
        .map(|m| (m.link.pod_uid, m.link.confirmed_by.series_id))
        .collect();
    assert_eq!(candidates, [("pod-a", a), ("pod-c", c)]);
    assert!(members
        .conditions
        .iter()
        .all(|m| m.inferred_via == "endpoint_slice"));
    let narrow = Grant {
        generations: BTreeMap::from([("svc-a", BTreeSet::from(["pod-c"]))]),
        ..auth()
    };
    let exact = Budget {
        max_queries: 1,
        max_fanout: 2,
        links: LinkBudget {
            max_samples: 1,
            max_links: 2,
            ..MAX.links
        },
        ..MAX
    };
    let read = |g: &Grant<'_>, flow, row: &Value, budget| {
        links.resolve_observed(g, flow, &pool, &input(row), Signals::Both, budget)
    };
    let observed = read(&narrow, FLOW, &row, exact).unwrap();
    assert_eq!(read(&wide, FLOW, &row, exact).unwrap(), observed);
    assert!(observed.gaps.is_empty());
    assert_eq!(observed.conditions.len(), 2);
    for (condition, binding) in observed.conditions.iter().zip([LOGS, TRACES]) {
        let link = condition.link;
        assert_eq!(condition.inferred_via, "observed_via_service");
        assert_eq!((condition.service_uid, link.pod_uid), ("svc-a", "pod-c"));
        assert_eq!((link.binding, link.window), (binding, range(14, 15)));
        assert_eq!(link.confirmed_by.series_id, c);
        assert_eq!(link.confirmed_by.timestamp_ms, 14);
    }
    // At 15 only the caller has a point. Neither neighboring point counts.
    for (field, value) in [
        ("at_ms", json!(15)),
        ("backend", Value::Null),
        ("service", Value::Null),
        ("caller", Value::Null),
    ] {
        let mut incomplete = row.clone();
        incomplete[field] = value;
        assert_eq!(
            read(&wide, FLOW, &incomplete, exact),
            Err(LinkError::Unknown)
        );
    }
    assert_eq!(read(&auth(), FLOW, &row, exact), Err(LinkError::Forbidden));
    for denied in [
        FlowGrant {
            callers: &[],
            ..FLOW
        },
        FlowGrant {
            services: &[],
            ..FLOW
        },
        FlowGrant {
            slices: &[],
            ..FLOW
        },
        // Flow access must cover even the unqueried sibling.
        FlowGrant {
            backends: &["pod-c"],
            ..FLOW
        },
    ] {
        assert_eq!(read(&wide, denied, &row, exact), Err(LinkError::Forbidden));
    }
    for low in [
        Budget {
            max_fanout: 1,
            ..exact
        },
        Budget {
            max_items: 1,
            ..exact
        },
        Budget {
            max_queries: 0,
            ..exact
        },
    ] {
        assert_eq!(read(&wide, FLOW, &row, low), Err(LinkError::Budget));
    }

    // A proven self-call on C cannot complete the inventory if A's binding
    // is absent. Both the event and the matching sample are still present.
    pods["confirmed_bindings"].as_array_mut().unwrap().remove(0);
    let incomplete = replay(&[services], &[pods]);
    row["caller"] = row["backend"].clone();
    let partial = incomplete.register(&[LOGS]).unwrap();
    assert_eq!(
        partial.resolve_observed(&wide, FLOW, &pool, &input(&row), Signals::Logs, exact),
        Err(LinkError::Unknown)
    );
}

#[test]
fn both_host_attestations_and_the_entire_wire_captures_must_agree() {
    let services = export(SERVICE_WATCH);
    let pods = export(POD_WATCH);
    let reject =
        |s: Export<'_, '_>, p: Export<'_, '_>| Capture::import_watch(s, p, Limits::MAX).err();
    let mut other = pods;
    other.source.owner.namespace = "dev";
    assert_eq!(reject(services, other), Some(LinkError::Forbidden));
    other = pods;
    other.source.issuer = "foreign";
    assert_eq!(reject(services, other), Some(LinkError::Forbidden));
    other = pods;
    other.sample_clock = "receipt-clock";
    assert_eq!(reject(services, other), Some(LinkError::Forbidden));
    let mut blank = services;
    blank.sample_clock = " ";
    other.sample_clock = " ";
    assert_eq!(reject(blank, other), Some(LinkError::InvalidInput));

    let mut relist: Value = serde_json::from_slice(SERVICE_WATCH).unwrap();
    relist[1]["endpoint_slices"]["issuer"] = json!("foreign");
    let bytes = serde_json::to_vec(&relist).unwrap();
    assert_eq!(reject(export(&bytes), pods), Some(LinkError::Forbidden));
    let mut tail = first(POD_WATCH);
    tail["watch"][1]["continuous"] = json!(false);
    tail["watch"][2]["confirmed_bindings"][0]["metadata"]["namespace"] = json!("dev");
    let bytes = serde_json::to_vec(&[tail]).unwrap();
    assert_eq!(reject(services, export(&bytes)), Some(LinkError::Forbidden));
}

#[test]
fn input_history_and_deadline_are_shared_across_both_importers() {
    let services = export(SERVICE_WATCH);
    let pods = export(POD_WATCH);
    let exact = Limits {
        max_input_bytes: SERVICE_WATCH.len() + POD_WATCH.len(),
        ..Limits::MAX
    };
    assert!(Capture::import_watch(services, pods, exact).is_ok());
    let small = Limits {
        max_history_bytes: 5 * 256,
        ..exact
    };
    for low in [
        Limits {
            max_input_bytes: exact.max_input_bytes - 1,
            ..exact
        },
        small,
        Limits {
            timeout: Duration::ZERO,
            ..exact
        },
    ] {
        assert_eq!(
            Capture::import_watch(services, pods, low).err(),
            Some(LinkError::Budget)
        );
    }
    // No Service frames. The paired Pod history must still fit its share.
    let mut empty = first(SERVICE_WATCH);
    empty["watch"] = json!([]);
    let bytes = serde_json::to_vec(&[empty]).unwrap();
    assert_eq!(
        Capture::import_watch(export(&bytes), pods, small).err(),
        Some(LinkError::Budget)
    );
}
