// SPDX-License-Identifier: Apache-2.0

#[path = "observed/batch.rs"]
mod batch;

use super::demo::links::FlowGrant;
use super::*;

const SOURCE: FlowGrant<'static> = FlowGrant {
    owner: OWNER,
    source: "private-flow-export",
    from_ms: 10,
    until_ms: 40,
    callers: &["pod-a", "pod-b"],
    services: &["service-1", "service-2"],
    slices: &["slice-1", "slice-c", "new-slice"],
    backends: &["pod-a", "pod-b", "pod-c"],
};

fn paired() -> Value {
    json!({
        "scope":2, "cluster":"east", "namespace":"prod", "source":SOURCE.source,
        "event_id":"private-pair", "at_ms":14, "protocol":"TCP",
        "caller":{"pod_uid":"pod-a", "instance":"192.0.2.8:8080"},
        "service":{"vip":"10.96.0.42:80", "service_uid":"service-1"},
        "backend":{"pod_uid":"pod-c", "instance":"192.0.2.9:8080"}
    })
}

fn one(event: Value) -> Vec<u8> {
    serde_json::to_vec(&[event]).unwrap()
}

fn peer_only() -> Grant<'static> {
    Grant {
        generations: BTreeMap::from([("service-1", BTreeSet::from(["pod-c"]))]),
        ..grant().unwrap()
    }
}

fn peer(pool: &mut Pool, extra: &[(&str, &str)]) -> SeriesDef {
    let mut labels = vec![("pod", "peer"), ("instance", "192.0.2.9:8080")];
    labels.extend_from_slice(extra);
    define(pool, OWNER.scope, &labels)
}

#[test]
fn two_live_candidates_but_only_the_directly_observed_pod_is_queried() {
    let capture = rolling();
    let links = capture.register(&[TRACES, LOGS]).unwrap();
    let (_root, mut pool) = setup();
    let caller = define(&mut pool, OWNER.scope, &[("pod_uid", "pod-a")]);
    let backend = peer(&mut pool, &[("pod_uid", "pod-c")]);
    let (a, c) = (caller.series_id, backend.series_id);
    commit(
        &mut pool,
        vec![caller, backend],
        &[(a, 14, 5.0), (c, 14, 0.0)],
    );

    let mut wide = peer_only();
    wide.generations
        .get_mut("service-1")
        .unwrap()
        .insert("pod-a");
    let members = links
        .resolve(&wide, &pool, 14, 15, Signals::Logs, MAX)
        .unwrap();
    assert_eq!(members.conditions.len(), 2);
    let exact = Budget {
        max_queries: 1,
        max_fanout: 2,
        links: LinkBudget {
            max_samples: 1,
            max_links: 2,
            ..LinkBudget::MAX
        },
        ..MAX
    };
    let input = one(paired());
    let read = |g: &Grant<'_>, signals| {
        links
            .resolve_observed(g, SOURCE, &pool, &input, signals, exact)
            .unwrap()
    };
    let narrow = peer_only();
    let plan = read(&narrow, Signals::Both);
    assert_eq!(read(&wide, Signals::Both), plan);
    assert!(plan.gaps.is_empty());
    assert_eq!(
        plan.watermark,
        ReadWatermark::new(Epoch::FIRST, TabletSeq::FIRST)
    );
    assert_eq!(plan.conditions.len(), 2);
    for (i, (signal, binding)) in [(Signals::Logs, LOGS), (Signals::Traces, TRACES)]
        .into_iter()
        .enumerate()
    {
        let single = read(&narrow, signal);
        assert_eq!(single.conditions.as_slice(), &plan.conditions[i..=i]);
        let condition = &single.conditions[0];
        let link = condition.link;
        assert_eq!((link.owner, link.binding), (OWNER, binding));
        assert_eq!(
            (link.confirmed_by.series_id, link.confirmed_by.timestamp_ms),
            (c, 14)
        );
        assert_eq!(
            (condition.service_uid, link.pod_uid),
            ("service-1", "pod-c")
        );
        assert_eq!(condition.inferred_via, "observed_via_service");
        assert_eq!(link.window, range(14, 15));
    }
    let printed = serde_json::to_string(&plan).unwrap();
    for private in [
        "private-flow-export",
        "private-pair",
        "pod-a",
        "caller",
        "event_id",
        "at_ms",
        "instance",
        "192.0.2.",
        "10.96.",
        "slice-c",
        "peer",
        "http_requests_total",
        "never-export-this",
        "://",
    ] {
        assert!(!printed.contains(private), "{private}");
    }
}

#[test]
fn vip_direct_socket_missing_or_conflicting_uids_and_split_events_cannot_supply_a_path() {
    let capture = rolling();
    let links = capture.register(&[LOGS]).unwrap();
    let (_root, mut pool) = setup();
    let backend = peer(&mut pool, &[]);
    let id = backend.series_id;
    commit(&mut pool, vec![backend], &[(id, 12, 3.0), (id, 14, 4.0)]);
    let auth = peer_only();
    let reject = |raw: &[u8]| {
        links
            .resolve_observed(&auth, SOURCE, &pool, raw, Signals::Logs, MAX)
            .unwrap_err()
    };
    for (pointer, value) in [
        ("/caller", Value::Null),
        ("/caller/pod_uid", Value::Null),
        ("/caller/pod_uid", json!("pod-b")),
        ("/caller/instance", json!("192.0.2.9:8080")),
        ("/backend", Value::Null),
        ("/backend/pod_uid", Value::Null),
        ("/backend/pod_uid", json!("pod-a")),
        ("/backend/instance", json!("192.0.2.9:8081")),
        ("/service", Value::Null),
        ("/service/service_uid", Value::Null),
        ("/service/service_uid", json!("service-2")),
        ("/service/vip", json!("10.96.0.42:81")),
        ("/at_ms", json!(12)), // Both Pods live, peer outside membership.
        ("/at_ms", json!(20)), // No certified placement.
    ] {
        let mut event = paired();
        *event.pointer_mut(pointer).unwrap() = value;
        assert_eq!(reject(&one(event)), LinkError::Unknown, "{pointer}");
    }
    let mut vip = paired();
    vip["backend"] = Value::Null;
    let mut direct = paired();
    direct["service"] = Value::Null;
    direct["event_id"] = json!("another-pair");
    for rows in [
        json!([]),
        json!([vip, direct]),
        json!([paired(), paired()]),
        json!([paired(), direct]),
    ] {
        assert_eq!(
            reject(&serde_json::to_vec(&rows).unwrap()),
            LinkError::InvalidInput
        );
    }
    let mut injected = paired();
    injected["path"] = json!("observed_via_service");
    assert_eq!(reject(&one(injected)), LinkError::InvalidInput);
    assert_eq!(reject(&vec![b' '; (256 << 10) + 1]), LinkError::Budget);
}

#[test]
fn both_grants_and_bound_signals_are_checked_before_tablet_access() {
    let capture = rolling();
    let links = capture.register(&[LOGS]).unwrap();
    let (_root, pool) = setup();
    let missing = || Grant {
        tablet: TabletId(99),
        ..peer_only()
    };
    let input = one(paired());
    let reject = |g: &Grant<'_>, source| {
        links
            .resolve_observed(g, source, &pool, &input, Signals::Logs, MAX)
            .unwrap_err()
    };
    assert_eq!(reject(&missing(), SOURCE), LinkError::Unavailable);
    let other = EntityScope {
        scope: ScopeId(3),
        ..OWNER
    };
    for source in [
        FlowGrant {
            owner: other,
            ..SOURCE
        },
        FlowGrant {
            source: "other",
            ..SOURCE
        },
        FlowGrant {
            until_ms: 14,
            ..SOURCE
        },
        FlowGrant {
            callers: &[],
            ..SOURCE
        },
        FlowGrant {
            services: &["service-2"],
            ..SOURCE
        },
        FlowGrant {
            slices: &["slice-c"],
            ..SOURCE
        },
        FlowGrant {
            backends: &["pod-a"],
            ..SOURCE
        },
        // Even an unqueried sibling needs flow inventory authorization.
        FlowGrant {
            backends: &["pod-c"],
            ..SOURCE
        },
    ] {
        assert_eq!(reject(&missing(), source), LinkError::Forbidden);
    }
    for g in [
        Grant {
            owner: other,
            ..missing()
        },
        Grant {
            window: range(10, 14),
            ..missing()
        },
        Grant {
            service: "other",
            ..missing()
        },
        Grant {
            tcp_vip: "10.96.0.42:81".parse().unwrap(),
            ..missing()
        },
        Grant {
            generations: BTreeMap::from([
                ("service-1", BTreeSet::from(["pod-a"])),
                ("service-2", BTreeSet::from(["pod-c"])),
            ]),
            ..missing()
        },
    ] {
        assert_eq!(reject(&g, SOURCE), LinkError::Forbidden);
    }
    assert_eq!(
        reject(
            &Grant {
                metric: "rate(x[1m])",
                ..missing()
            },
            SOURCE
        ),
        LinkError::InvalidInput
    );
    assert_eq!(
        links.resolve_observed(&missing(), SOURCE, &pool, &input, Signals::Both, MAX),
        Err(LinkError::Unbound)
    );
    assert_eq!(
        ServiceLinks::default().resolve_observed(
            &missing(),
            SOURCE,
            &pool,
            &input,
            Signals::Logs,
            MAX
        ),
        Err(LinkError::Disabled)
    );
}

#[test]
fn no_borrowing_from_a_neighboring_millisecond_another_member_or_pending_and_stale_points() {
    let capture = rolling();
    let links = capture.register(&[TRACES]).unwrap();
    let (_root, mut pool) = setup();
    let caller = define(&mut pool, OWNER.scope, &[]);
    let backend = peer(&mut pool, &[]);
    let (a, c) = (caller.series_id, backend.series_id);
    commit(
        &mut pool,
        vec![caller, backend],
        &[(a, 14, 1.0), (c, 13, 2.0), (c, 15, 3.0)],
    );
    let input = one(paired());
    let auth = peer_only();
    let read =
        |pool: &Pool| links.resolve_observed(&auth, SOURCE, pool, &input, Signals::Traces, MAX);
    let next = submit(&mut pool, vec![], &[(c, 14, 0.0)]).unwrap();
    assert_eq!(read(&pool), Err(LinkError::Unknown));
    pool.advance_committed_seq(TABLET, Epoch::FIRST, next)
        .unwrap();
    let live = read(&pool).unwrap();
    assert_eq!(live.watermark.committed_seq, next);
    assert_eq!(live.conditions[0].link.confirmed_by.series_id, c);
    let stale = f64::from_bits(hourwing_promql::STALE_NAN);
    commit(&mut pool, vec![], &[(c, 14, stale)]);
    assert_eq!(read(&pool), Err(LinkError::Unknown));
    pool.fence_tablet(TABLET, Epoch(2)).unwrap();
    assert_eq!(read(&pool), Err(LinkError::Unavailable));
}

#[test]
fn same_vip_and_pod_socket_do_not_carry_authorization_or_evidence_across_generations() {
    let capture = recreated();
    let links = capture.register(&[LOGS]).unwrap();
    let (_root, mut pool) = setup();
    let def = define(&mut pool, OWNER.scope, &[]);
    let id = def.series_id;
    commit(&mut pool, vec![def], &[(id, 19, 1.0), (id, 30, 2.0)]);
    let mut auth = grant().unwrap();
    let read = |g: &Grant<'_>, event: &Value| {
        links.resolve_observed(g, SOURCE, &pool, &one(event.clone()), Signals::Logs, MAX)
    };
    let mut event = paired();
    event["at_ms"] = json!(19);
    event["backend"] = event["caller"].clone();
    let old = read(&auth, &event).unwrap();
    assert_eq!(old.conditions[0].link.pod_uid, "pod-a");
    event["at_ms"] = json!(30);
    event["caller"]["pod_uid"] = json!("pod-b");
    event["backend"]["pod_uid"] = json!("pod-b");
    assert_eq!(read(&auth, &event), Err(LinkError::Unknown)); // stale Service
    event["service"]["service_uid"] = json!("service-2");
    assert_eq!(read(&auth, &event), Err(LinkError::Forbidden));
    auth.generations
        .insert("service-2", BTreeSet::from(["pod-b"]));
    let new = read(&auth, &event).unwrap();
    assert_eq!(new.conditions[0].service_uid, "service-2");
    assert_eq!(new.conditions[0].link.window, range(30, 31));
    assert_eq!(new.conditions[0].link.pod_uid, "pod-b");
    for endpoint in ["caller", "backend"] {
        let mut stale = event.clone();
        stale[endpoint]["pod_uid"] = json!("pod-a");
        assert_eq!(read(&auth, &stale), Err(LinkError::Unknown));
    }
}

#[test]
fn contradictory_labels_on_the_observed_witness_are_never_exported() {
    let capture = rolling();
    let links = capture.register(&[LOGS]).unwrap();
    let auth = peer_only();
    for label in [
        ("k8s_pod_uid", "pod-a"),
        ("k8s_service_uid", "service-2"),
        ("node_uid", "another-node"),
    ] {
        let (_root, mut pool) = setup();
        let backend = peer(&mut pool, &[label]);
        let id = backend.series_id;
        commit(&mut pool, vec![backend], &[(id, 14, 1.0)]);
        assert_eq!(
            links.resolve_observed(&auth, SOURCE, &pool, &one(paired()), Signals::Logs, MAX),
            Err(LinkError::Forbidden)
        );
    }
}

#[test]
fn budget_covers_the_full_inventory_and_the_one_authorized_metric_read_without_prefixes() {
    let capture = rolling();
    let links = capture.register(&[LOGS, TRACES]).unwrap();
    let (_root, mut pool) = setup();
    let first = peer(&mut pool, &[("method", "GET")]);
    let second = peer(&mut pool, &[("method", "PUT")]);
    let (a, b) = (first.series_id, second.series_id);
    commit(
        &mut pool,
        vec![first, second],
        &[(a, 14, 1.0), (b, 14, 2.0)],
    );
    let auth = peer_only();
    let input = one(paired());
    let read = |budget| links.resolve_observed(&auth, SOURCE, &pool, &input, Signals::Both, budget);
    assert_eq!(read(MAX).unwrap().conditions.len(), 2);
    for low in [
        Budget {
            max_queries: 0,
            ..MAX
        },
        Budget {
            max_fanout: 1,
            ..MAX
        },
        Budget {
            max_items: 1,
            ..MAX
        },
        Budget {
            lookup_bytes: 1,
            ..MAX
        },
        Budget {
            links: LinkBudget {
                max_samples: 1,
                ..MAX.links
            },
            ..MAX
        },
        Budget {
            links: LinkBudget {
                max_links: 1,
                ..MAX.links
            },
            ..MAX
        },
        Budget {
            links: LinkBudget {
                timeout: Duration::ZERO,
                ..MAX.links
            },
            ..MAX
        },
    ] {
        assert_eq!(read(low), Err(LinkError::Budget));
    }
}
