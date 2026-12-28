// SPDX-License-Identifier: Apache-2.0

#[path = "expiry/corrections.rs"]
mod corrections;

use super::*;

fn peer() -> Value {
    json!({"pod_uid":"pod-c", "instance":"192.0.2.9:8080"})
}

fn peer_series(pool: &mut Pool) -> SeriesDef {
    define(
        pool,
        OWNER.scope,
        &[("pod", "peer"), ("instance", "192.0.2.9:8080")],
    )
}

// A calls C. A is deliberately absent from the EndpointSlice.
fn separate_caller() -> (Value, Value) {
    let (mut services, pods) = two_candidates();
    services["endpoint_slices"]["list"]["items"][0]["endpoints"]
        .as_array_mut()
        .unwrap()
        .remove(0);
    (services, pods)
}

#[test]
fn event_clock_expiry_preserves_exactly_the_original_committed_selectors() {
    let (mut services, mut pods) = separate_caller();
    services["watch"] = json!([pair(1100)]);
    let mut adjacent = cut(400);
    adjacent["observed_ms"] = json!(400);
    pods["watch"] = json!([adjacent, cut(1100)]);
    let capture = replay(&[services], &[pods]);
    let links = capture.register(&[LOGS, TRACES]).unwrap();
    let (_root, mut pool) = setup();
    let def = peer_series(&mut pool);
    let id = def.series_id;
    let rows = [14, 15, 1013, 1014].map(|ms| (id, ms, 1.0));
    commit(&mut pool, vec![def], &rows);
    let grant = Grant {
        window: range(8, 1100),
        generations: BTreeMap::from([("svc-a", BTreeSet::from(["pod-c"]))]),
        ..auth()
    };
    let source = FlowGrant {
        until_ms: 1100,
        ..FLOW
    };
    let mut row = event(14, "svc-a", "pod-a");
    row["backend"] = peer();
    let bytes = input(&row);
    let exact = Budget {
        max_queries: 1,
        max_fanout: 1,
        // Frame and inventory (6), backend and one later observation (2),
        // four breakpoints, two three-item rows and two caller lookups.
        max_items: 20,
        links: LinkBudget {
            max_samples: 1,
            max_links: 2,
            ..MAX.links
        },
        ..MAX
    };
    let original = links
        .resolve_observed(&grant, source, &pool, &bytes, Signals::Both, exact)
        .unwrap();
    assert_eq!(original.conditions.len(), 2);
    for c in &original.conditions {
        assert_eq!(c.link.window, range(14, 15));
        assert_eq!(c.link.confirmed_by.timestamp_ms, 14);
        assert_eq!(c.link.confirmed_by.series_id, id);
        assert_eq!((c.service_uid, c.link.pod_uid), ("svc-a", "pod-c"));
    }
    let read = |ms, ttl, budget| {
        links
            .observed_as_of(ms, ttl)
            .resolve(&grant, source, &pool, &bytes, Signals::Both, budget)
    };
    // Replaying late and then asking about an earlier instant never refreshes it.
    for ms in [14, 1014, 1013, 1099, 400] {
        let view = read(ms, 1, exact).unwrap();
        assert_eq!(view.historical, original);
        assert_eq!(view.recency.last_observed_ms, 14);
        assert_eq!(view.recency.as_of_ms, ms);
        assert_eq!(view.recency.expires_at_ms, 1014);
        assert_eq!(view.recency.is_recent(), ms < 1014);
        assert_eq!(view.recency.is_expired(), ms >= 1014);
    }
    for (ms, ttl) in [(13, 1), (14, 0), (14, 3601), (14, u32::MAX)] {
        assert_eq!(read(ms, ttl, exact), Err(LinkError::InvalidInput));
    }
    let low = Budget {
        max_items: exact.max_items - 1,
        ..exact
    };
    assert!(read(14, 1, low).unwrap().recency.is_recent());
    assert_eq!(read(1013, 1, low), Err(LinkError::Budget));
    for budget in [
        Budget {
            max_queries: 0,
            ..exact
        },
        Budget {
            max_fanout: 0,
            ..exact
        },
        Budget {
            lookup_bytes: 1,
            ..exact
        },
        Budget {
            links: LinkBudget {
                max_links: 1,
                ..exact.links
            },
            ..exact
        },
        Budget {
            links: LinkBudget {
                max_samples: 0,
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
        assert_eq!(read(1013, 1, budget), Err(LinkError::Budget));
    }
}

// Every scenario has real committed points on both sides of the cut.
// The new event must work, even when the old one has identical addresses.
fn assert_withdrawn(
    capture: &Capture<'_>,
    pool: &Pool,
    grant: &Grant<'_>,
    old: Value,
    fresh: Value,
    reason: &str,
) {
    let links = capture.register(&[LOGS]).unwrap();
    let bytes = input(&old);
    let historical = links
        .resolve_observed(grant, FLOW, pool, &bytes, Signals::Logs, MAX)
        .unwrap();
    let read = |ms, input: &[u8]| {
        links
            .observed_as_of(ms, 1)
            .resolve(grant, FLOW, pool, input, Signals::Logs, MAX)
            .unwrap()
    };
    assert!(read(19, &bytes).recency.is_recent());
    for ms in [20, 30] {
        let view = read(ms, &bytes);
        assert_eq!(view.historical, historical);
        assert_eq!(view.recency.expires_at_ms, 1016);
        assert!(!view.recency.is_recent());
        assert!(!view.recency.is_expired());
        assert_eq!(serde_json::to_value(view.recency.status).unwrap(), reason);
    }
    let replacement = read(30, &input(&fresh));
    assert!(replacement.recency.is_recent());
    assert_eq!(
        replacement.historical.conditions[0].link.window,
        range(30, 31)
    );
}

#[test]
fn actual_pod_delete_and_ip_reuse_retire_either_role_before_expiry() {
    let (_root, mut pool) = setup();
    let def = peer_series(&mut pool);
    let alias = define(&mut pool, OWNER.scope, &[]);
    let (c, a) = (def.series_id, alias.series_id);
    commit(
        &mut pool,
        vec![def, alias],
        &[(a, 16, 1.0), (a, 30, 2.0), (c, 16, 3.0), (c, 30, 4.0)],
    );
    let (mut services, mut pods) = separate_caller();
    // Keep the fixture's DELETED A, ADDED B and successful Binding. Make
    // the intervening cuts adjacent for unaffected C on both sides.
    pods["watch"] = first(POD_WATCH)["watch"].clone();
    pods["watch"][1]["observed_ms"] = json!(20);
    pods["watch"][2]["observed_ms"] = json!(28);
    services["watch"] = json!([pair(40)]);
    let capture = replay(&[services], std::slice::from_ref(&pods));
    let mut grant = auth();
    grant
        .generations
        .get_mut("svc-a")
        .unwrap()
        .extend(["pod-b", "pod-c"]);
    let mut old = event(16, "svc-a", "pod-a");
    let mut fresh = event(30, "svc-a", "pod-b");
    old["backend"] = peer();
    fresh["backend"] = peer();
    assert_withdrawn(
        &capture,
        &pool,
        &grant,
        old,
        fresh,
        "unknown_caller_continuity",
    );

    // Reverse the roles. Keep the same Service and move its Slice to B.
    let mut services = first(SERVICE_WATCH);
    let mut slice = services["endpoint_slices"]["list"]["items"][0].clone();
    slice["apiVersion"] = json!("discovery.k8s.io/v1");
    slice["kind"] = json!("EndpointSlice");
    slice["metadata"]["resourceVersion"] = json!("replaced");
    slice["endpoints"][0]["targetRef"]["uid"] = json!("pod-b");
    services["watch"] = json!([pair(20), pair(28), pair(40)]);
    services["watch"][1]["endpoint_slices"]["events"] = json!([{"type":"MODIFIED","object":slice}]);
    let capture = replay(&[services], &[pods]);
    let mut old = event(16, "svc-a", "pod-a");
    let mut fresh = event(30, "svc-a", "pod-b");
    old["caller"] = peer();
    fresh["caller"] = peer();
    assert_withdrawn(
        &capture,
        &pool,
        &grant,
        old,
        fresh,
        "unknown_membership_continuity",
    );
}

#[test]
fn service_delete_and_recreate_at_the_same_vip_never_carries_forward_old_traffic() {
    let mut services = first(SERVICE_WATCH);
    services["watch"] = json!([pair(20), pair(28), pair(40)]);
    for (stream, api, kind, uid) in [
        ("services", "v1", "Service", "svc-b"),
        (
            "endpoint_slices",
            "discovery.k8s.io/v1",
            "EndpointSlice",
            "slice-b",
        ),
    ] {
        let mut old = services[stream]["list"]["items"][0].clone();
        old["apiVersion"] = json!(api);
        old["kind"] = json!(kind);
        let mut replacement = old.clone();
        replacement["metadata"]["uid"] = json!(uid);
        if stream == "endpoint_slices" {
            replacement["metadata"]["ownerReferences"][0]["uid"] = json!("svc-b");
        }
        services["watch"][1][stream]["events"] = json!([
            {"type":"DELETED","object":old}, {"type":"ADDED","object":replacement}
        ]);
    }
    let mut pods = first(POD_WATCH);
    pods["watch"] = json!([cut(40)]);
    let capture = replay(&[services], &[pods]);
    let (_root, mut pool) = setup();
    populate(&mut pool);
    let mut grant = auth();
    grant.generations.get_mut("svc-b").unwrap().insert("pod-a");
    let old = event(16, "svc-a", "pod-a");
    assert_withdrawn(
        &capture,
        &pool,
        &grant,
        old.clone(),
        event(30, "svc-b", "pod-a"),
        "unknown_membership_continuity",
    );
    let links = capture.register(&[LOGS]).unwrap();
    for denied in [
        FlowGrant {
            services: &["svc-a"],
            ..FLOW
        },
        FlowGrant {
            slices: &["slice-a"],
            ..FLOW
        },
    ] {
        assert_eq!(
            links.observed_as_of(30, 1).resolve(
                &grant,
                denied,
                &pool,
                &input(&old),
                Signals::Logs,
                MAX
            ),
            Err(LinkError::Forbidden)
        );
    }
}

#[test]
fn relisting_identical_uids_and_sockets_on_any_stream_only_allows_a_fresh_event() {
    let (_root, mut pool) = setup();
    populate(&mut pool);
    for stream in ["services", "endpoint_slices", "pods"] {
        let mut s = first(SERVICE_WATCH);
        let mut p = first(POD_WATCH);
        s["watch"] = json!([pair(40)]);
        p["watch"] = json!([cut(40)]);
        let mut relist = if stream == "pods" {
            p.clone()
        } else {
            s.clone()
        };
        relist["requested_ms"] = json!(26);
        relist["observed_ms"] = json!(27);
        let capture = if stream == "pods" {
            p["watch"] = json!([cut(20), cut(22)]);
            p["watch"][1]["continuous"] = json!(false);
            replay(&[s], &[p, relist])
        } else {
            s["watch"] = json!([pair(20), pair(22)]);
            s["watch"][1][stream]["continuous"] = json!(false);
            replay(&[s, relist], &[p])
        };
        assert_withdrawn(
            &capture,
            &pool,
            &auth(),
            event(16, "svc-a", "pod-a"),
            event(30, "svc-a", "pod-a"),
            "unknown_membership_continuity",
        );
    }
}

#[test]
fn both_grants_must_include_the_original_and_review_instants_even_after_expiry() {
    let mut services = first(SERVICE_WATCH);
    let mut pods = first(POD_WATCH);
    services["watch"] = json!([pair(40)]);
    pods["watch"] = json!([cut(40)]);
    let capture = replay(&[services], &[pods]);
    let links = capture.register(&[LOGS]).unwrap();
    let (_root, pool) = setup();
    let bytes = input(&event(16, "svc-a", "pod-a"));
    let reject = |grant: &Grant<'_>, source, ms| {
        links
            .observed_as_of(ms, 1)
            .resolve(grant, source, &pool, &bytes, Signals::Logs, MAX)
            .unwrap_err()
    };
    // A forbidden review must fail before the missing tablet is accessed.
    let missing = || Grant {
        tablet: TabletId(99),
        window: range(16, 1100),
        ..auth()
    };
    let wide = FlowGrant {
        from_ms: 16,
        until_ms: 1100,
        ..FLOW
    };
    for ms in [30, 1016] {
        assert_eq!(reject(&missing(), wide, ms), LinkError::Unavailable);
        for flow in [
            FlowGrant {
                from_ms: 17,
                ..wide
            },
            FlowGrant {
                until_ms: ms,
                ..wide
            },
            FlowGrant {
                callers: &[],
                ..wide
            },
            FlowGrant {
                backends: &[],
                ..wide
            },
            FlowGrant {
                slices: &[],
                ..wide
            },
            FlowGrant {
                services: &[],
                ..wide
            },
        ] {
            assert_eq!(reject(&missing(), flow, ms), LinkError::Forbidden);
        }
        for grant in [
            Grant {
                window: range(17, 1100),
                ..missing()
            },
            Grant {
                window: range(16, ms),
                ..missing()
            },
            Grant {
                generations: BTreeMap::from([("svc-a", BTreeSet::from(["pod-b"]))]),
                ..missing()
            },
        ] {
            assert_eq!(reject(&grant, wide, ms), LinkError::Forbidden);
        }
    }
}

#[test]
fn no_missing_uid_pending_sample_or_neighbor_can_certify_the_event() {
    let mut services = first(SERVICE_WATCH);
    let mut pods = first(POD_WATCH);
    services["watch"] = json!([pair(40)]);
    pods["watch"] = json!([cut(40)]);
    let capture = replay(&[services], &[pods]);
    let links = capture.register(&[LOGS]).unwrap();
    let (_root, mut pool) = setup();
    let def = define(&mut pool, OWNER.scope, &[]);
    let id = def.series_id;
    commit(&mut pool, vec![def], &[(id, 15, 1.0), (id, 30, 2.0)]);
    let row = event(16, "svc-a", "pod-a");
    let bytes = input(&row);
    let read = |pool: &Pool, bytes: &[u8]| {
        links
            .observed_as_of(30, 1)
            .resolve(&auth(), FLOW, pool, bytes, Signals::Logs, MAX)
    };
    let seq = submit(&mut pool, vec![], &[(id, 16, 0.0)]).unwrap();
    assert_eq!(read(&pool, &bytes), Err(LinkError::Unknown));
    pool.advance_committed_seq(TABLET, Epoch::FIRST, seq)
        .unwrap();
    assert!(read(&pool, &bytes).unwrap().recency.is_recent());
    for field in [
        "/caller/pod_uid",
        "/backend/pod_uid",
        "/service/service_uid",
    ] {
        let mut incomplete = row.clone();
        *incomplete.pointer_mut(field).unwrap() = Value::Null;
        assert_eq!(read(&pool, &input(&incomplete)), Err(LinkError::Unknown));
    }
    let duplicate = serde_json::to_vec(&[&row, &row]).unwrap();
    assert_eq!(read(&pool, &duplicate), Err(LinkError::InvalidInput));
    assert_eq!(
        ServiceLinks::default().observed_as_of(30, 1).resolve(
            &auth(),
            FLOW,
            &pool,
            &bytes,
            Signals::Logs,
            MAX
        ),
        Err(LinkError::Disabled)
    );
    let stale = f64::from_bits(hourwing_promql::STALE_NAN);
    commit(&mut pool, vec![], &[(id, 16, stale)]);
    assert_eq!(read(&pool, &bytes), Err(LinkError::Unknown));
}

#[test]
fn overflowing_event_deadline_is_rejected_before_storage() {
    let at = i64::MAX - 500;
    let mut services = first(SERVICE_WATCH);
    let mut pods = first(POD_WATCH);
    for list in [&mut services, &mut pods] {
        list["requested_ms"] = json!(at - 2);
        list["observed_ms"] = json!(at - 1);
    }
    services["watch"] = json!([pair(at + 10)]);
    pods["watch"] = json!([cut(at + 10)]);
    let capture = replay(&[services], &[pods]);
    let links = capture.register(&[LOGS]).unwrap();
    let (_root, pool) = setup();
    let grant = Grant {
        window: range(at, i64::MAX),
        tablet: TabletId(99),
        ..auth()
    };
    let source = FlowGrant {
        from_ms: at,
        until_ms: i64::MAX,
        ..FLOW
    };
    let row = input(&event(at, "svc-a", "pod-a"));
    assert_eq!(
        links.resolve_observed(&grant, source, &pool, &row, Signals::Logs, MAX),
        Err(LinkError::Unavailable)
    );
    assert_eq!(
        links
            .observed_as_of(at, 1)
            .resolve(&grant, source, &pool, &row, Signals::Logs, MAX),
        Err(LinkError::InvalidInput)
    );
}
