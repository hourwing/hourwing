// SPDX-License-Identifier: Apache-2.0
//! The same example, Kubernetes captures and real local tablet as the CLI.

#![forbid(unsafe_code)]

#[path = "../examples/kube_service_links/main.rs"]
pub mod demo;
#[path = "kube_service_links/observed.rs"]
mod observed;
#[path = "kube_service_links/observed_batch.rs"]
mod observed_batch;
#[path = "kube_service_links/observed_capture.rs"]
mod observed_capture;
#[path = "kube_service_links/watch.rs"]
mod watch;

use demo::links::{Budget, Capture, Gap, Grant, Reason, ServiceLinks};
use demo::{grant, new_pool, submit, Pool, LOGS, OWNER, PODS, SERVICES, TABLET, TRACES};
use hourwing_cluster::entity_links::{DataLinkBinding, LinkBudget, LinkError, Signals};
use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::series::entity::EntityScope;
use hourwing_tablet_contract::{
    CanonicalLabel, Epoch, OriginSeq, ReadWatermark, ScopeId, SeriesDef, SeriesId, SimClock,
    SimStepEngine, SlotId, TabletId, TabletSeq, TabletStorageEngine, TimeRange,
};
use hourwing_tablet_store::TabletPoolConfig;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

const MAX: Budget = Budget::MAX;

fn setup() -> (tempfile::TempDir, Pool) {
    let root = tempfile::tempdir().unwrap();
    let pool = new_pool(root.path()).unwrap();
    (root, pool)
}

fn define(pool: &mut Pool, scope: ScopeId, extra: &[(&str, &str)]) -> SeriesDef {
    let mut labels = BTreeMap::from([
        ("__name__", "http_requests_total"),
        ("cluster", "east"),
        ("namespace", "prod"),
        ("pod", "checkout-pod"),
        ("instance", "192.0.2.8:8080"),
        ("private", "never-export-this"),
    ]);
    labels.extend(extra.iter().copied());
    let labels = labels
        .into_iter()
        .map(|(name, value)| CanonicalLabel::new(name, value).unwrap())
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

fn range(from: i64, until: i64) -> TimeRange {
    TimeRange::half_open(from, until).unwrap()
}

#[test]
fn cli_requires_opt_in_and_prints_only_registered_selectors_with_review_evidence() {
    let mut out = Vec::new();
    assert!(demo::run(&[], &mut out).is_err());
    assert!(demo::run(&["arbitrary-query".into()], &mut out).is_err());
    assert!(out.is_empty());
    demo::run(&["--enable".into()], &mut out).unwrap();
    let printed = String::from_utf8(out).unwrap();
    for private in [
        "http_requests_total",
        "checkout-pod",
        "192.0.2.",
        "10.96.",
        "://",
        "arbitrary-query",
    ] {
        assert!(!printed.contains(private));
    }
    let report: Value = serde_json::from_str(&printed).unwrap();
    assert_eq!(report["scope"], 2);
    assert_eq!(report["cluster"], "east");
    assert_eq!(report["namespace"], "prod");
    assert_eq!(report["watermark"], json!({"epoch":1,"committed_seq":1}));
    assert_eq!(
        report["gaps"],
        json!([
            {"reason":"unknown_membership","from_ms":8,"until_ms":10},
            {"reason":"unknown_membership","from_ms":20,"until_ms":30},
            {"reason":"unknown_membership","from_ms":40,"until_ms":42}
        ])
    );
    let conditions = report["conditions"].as_array().unwrap();
    assert_eq!(conditions.len(), 4);
    let series = &conditions[0]["link"]["confirmed_by"]["series_id"];
    assert!(series.as_u64().is_some_and(|id| id != 0));
    for (i, condition) in conditions.iter().enumerate() {
        let (pod, from, last) = if i < 2 {
            ("pod-a", 10, 19)
        } else {
            ("pod-b", 30, 39)
        };
        let binding = if i % 2 == 0 {
            json!({"signal":"logs","source_id":3,"severity_min":"Warn","limit":50})
        } else {
            json!({"signal":"traces","source_id":7,"error_only":true,"limit":20})
        };
        assert_eq!(
            *condition,
            json!({
                "service_uid":"service-1", "inferred_via":"endpoint_slice",
                "link": {
                    "pod_uid":pod, "inclusive_ms":{"min_ts":from,"max_ts":last},
                    "binding":binding, "confirmed_by":{"series_id":series,"timestamp_ms":from}
                }
            })
        );
    }
}

fn recreated() -> Capture<'static> {
    let mut frames: Vec<Value> = serde_json::from_slice(SERVICES).unwrap();
    frames[1]["services"][0]["metadata"]["uid"] = json!("service-2");
    let meta = &mut frames[1]["endpoint_slices"][0]["metadata"];
    meta["uid"] = json!("new-slice");
    meta["ownerReferences"][0]["uid"] = json!("service-2");
    Capture::import(OWNER, &serde_json::to_vec(&frames).unwrap(), PODS).unwrap()
}

#[test]
fn same_name_and_ip_reuse_obey_committed_winners_and_exact_generation_through_reopen() {
    let capture = recreated();
    let links = capture.register(&[LOGS, TRACES]).unwrap();
    let mut auth = grant().unwrap();
    auth.generations = BTreeMap::from([
        ("service-1", BTreeSet::from(["pod-a"])),
        ("service-2", BTreeSet::from(["pod-b"])),
    ]);
    let (root, mut pool) = setup();
    let def = define(&mut pool, OWNER.scope, &[]);
    let id = def.series_id;
    // One UID-less series outlives both Pods. The points exactly at the
    // exclusive upper bounds and in the recovery hole cannot witness either.
    commit(
        &mut pool,
        vec![def],
        &[9, 19, 20, 24, 29, 40].map(|ms| (id, ms, 1.0)),
    );
    let stale = f64::from_bits(hourwing_promql::STALE_NAN);
    let next = submit(&mut pool, vec![], &[(id, 19, stale), (id, 30, 0.0)]).unwrap();
    let read = |pool: &Pool| {
        links
            .resolve(&auth, pool, 10, 40, Signals::Traces, MAX)
            .unwrap()
    };
    let before = read(&pool);
    assert_eq!(
        before.watermark,
        ReadWatermark::new(Epoch::FIRST, TabletSeq::FIRST)
    );
    assert_eq!(before.conditions.len(), 1);
    let old = &before.conditions[0];
    assert_eq!((old.service_uid, old.link.pod_uid), ("service-1", "pod-a"));
    assert_eq!(old.link.owner, OWNER);
    assert_eq!(old.link.binding, TRACES);
    assert_eq!(old.link.window, range(10, 20));
    assert_eq!(old.link.confirmed_by.timestamp_ms, 19);
    assert_eq!(
        before.gaps,
        [
            Gap {
                from_ms: 20,
                until_ms: 30,
                reason: Reason::UnknownMembership
            },
            Gap {
                from_ms: 30,
                until_ms: 40,
                reason: Reason::NoCommittedSample {
                    service_uid: "service-2",
                    pod_uid: "pod-b"
                }
            }
        ]
    );
    pool.advance_committed_seq(TABLET, Epoch::FIRST, next)
        .unwrap();
    let after = read(&pool);
    assert_eq!(after.watermark.committed_seq, next);
    assert_eq!(after.conditions.len(), 1);
    let new = &after.conditions[0];
    assert_eq!((new.service_uid, new.link.pod_uid), ("service-2", "pod-b"));
    assert_eq!(new.link.window, range(30, 40));
    assert_eq!(new.link.confirmed_by.series_id, id);
    assert_eq!(new.link.confirmed_by.timestamp_ms, 30);
    assert_eq!(
        after.gaps[0].reason,
        Reason::NoCommittedSample {
            service_uid: "service-1",
            pod_uid: "pod-a"
        }
    );
    assert!(!serde_json::to_string(&after)
        .unwrap()
        .contains("never-export-this"));
    let single = links
        .resolve(&auth, &pool, 30, 31, Signals::Logs, MAX)
        .unwrap();
    assert_eq!(
        single.conditions[0].link.window,
        TimeRange::inclusive(30, 30).unwrap()
    );
    assert!(links
        .resolve(&auth, &pool, 31, 40, Signals::Logs, MAX)
        .unwrap()
        .conditions
        .is_empty());

    let parts = pool.sim_step_checkpoint_l0().unwrap();
    assert!(!parts.is_empty());
    for part in parts {
        pool.sim_step_compact_l0_to_l1(part.part_id).unwrap();
    }
    drop(pool);
    let reopened = Pool::open(
        RealFs::default(),
        root.path(),
        Arc::new(SimClock::new(1)),
        TabletPoolConfig::default(),
    )
    .unwrap();
    assert_eq!(read(&reopened), after);
}

#[test]
fn adjacent_service_generations_cannot_share_a_witness_even_if_the_pod_survives() {
    let mut frames: Vec<Value> = serde_json::from_slice(SERVICES).unwrap();
    frames[0]["until_ms"] = json!(15);
    let mut next = frames[0].clone();
    next["from_ms"] = json!(15);
    next["until_ms"] = json!(20);
    next["services"][0]["metadata"]["uid"] = json!("service-2");
    let meta = &mut next["endpoint_slices"][0]["metadata"];
    meta["uid"] = json!("slice-2");
    meta["ownerReferences"][0]["uid"] = json!("service-2");
    frames[1] = next;
    let capture = Capture::import(OWNER, &serde_json::to_vec(&frames).unwrap(), PODS).unwrap();
    let links = capture.register(&[LOGS]).unwrap();
    let mut auth = grant().unwrap();
    auth.generations
        .insert("service-2", BTreeSet::from(["pod-a"]));
    let (_root, mut pool) = setup();
    let def = define(&mut pool, OWNER.scope, &[("uid", "pod-a")]);
    let id = def.series_id;
    commit(&mut pool, vec![def], &[(id, 10, 1.0), (id, 14, 2.0)]);
    let read = |pool: &Pool, max_samples| {
        let budget = Budget {
            links: LinkBudget {
                max_samples,
                ..LinkBudget::MAX
            },
            ..MAX
        };
        links.resolve(&auth, pool, 10, 20, Signals::Logs, budget)
    };
    // Both points fall in the first interval. The second interval's
    // reserved allowance cannot be lent to the first one.
    assert_eq!(read(&pool, 2), Err(LinkError::Budget));
    let before = read(&pool, 4).unwrap();
    assert_eq!(before.conditions.len(), 1);
    assert_eq!(before.conditions[0].service_uid, "service-1");
    assert_eq!(before.conditions[0].link.window, range(10, 15));
    assert_eq!(
        before.gaps,
        [Gap {
            from_ms: 15,
            until_ms: 20,
            reason: Reason::NoCommittedSample {
                service_uid: "service-2",
                pod_uid: "pod-a"
            },
        }]
    );
    commit(&mut pool, vec![], &[(id, 15, 3.0)]);
    let after = read(&pool, 4).unwrap();
    assert_eq!(after.conditions.len(), 2);
    assert_eq!(after.conditions[0], before.conditions[0]);
    assert_eq!(after.conditions[1].service_uid, "service-2");
    assert_eq!(after.conditions[1].link.window, range(15, 20));
    assert_eq!(after.conditions[1].link.confirmed_by.timestamp_ms, 15);
    assert!(after.gaps.is_empty());
}

#[test]
fn denied_generation_late_member_or_missing_binding_precedes_any_tablet_access() {
    let capture = recreated();
    let links = capture.register(&[LOGS]).unwrap();
    let (_root, pool) = setup();
    // A missing tablet would fail with Unavailable if any prefix were read.
    let mut auth = Grant {
        tablet: TabletId(99),
        ..grant().unwrap()
    };
    let denied = |g: &Grant<'_>| {
        links
            .resolve(g, &pool, 8, 42, Signals::Logs, MAX)
            .unwrap_err()
    };
    assert_eq!(denied(&auth), LinkError::Forbidden);
    // pod-b already belongs to the *other* generation's allow-list.
    auth.generations
        .insert("service-2", BTreeSet::from(["pod-a"]));
    assert_eq!(denied(&auth), LinkError::Forbidden);
    auth.generations
        .insert("service-2", BTreeSet::from(["pod-b"]));
    assert_eq!(denied(&auth), LinkError::Unavailable);
    assert_eq!(
        ServiceLinks::default().resolve(&auth, &pool, 8, 42, Signals::Logs, MAX),
        Err(LinkError::Disabled)
    );
    assert!(matches!(
        capture.register(&[LOGS, LOGS]),
        Err(LinkError::InvalidInput)
    ));
    assert!(matches!(
        capture.register(&[DataLinkBinding::Traces {
            source_id: 1,
            error_only: false,
            limit: 0
        }]),
        Err(LinkError::InvalidInput)
    ));
    for signal in [Signals::Traces, Signals::Both] {
        assert_eq!(
            links.resolve(&auth, &pool, 8, 42, signal, MAX),
            Err(LinkError::Unbound)
        );
        assert_eq!(
            links.resolve(&auth, &pool, 21, 25, signal, MAX),
            Err(LinkError::Unbound)
        );
    }
    assert_eq!(
        capture
            .register(&[])
            .unwrap()
            .resolve(&auth, &pool, 8, 42, Signals::Logs, MAX),
        Err(LinkError::Unbound)
    );
    for other in [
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
        auth.owner = other;
        assert_eq!(denied(&auth), LinkError::Forbidden);
        assert!(matches!(
            Capture::import(other, SERVICES, PODS),
            Err(LinkError::Forbidden)
        ));
    }
    auth.owner = OWNER;
    auth.window = range(8, 41);
    assert_eq!(denied(&auth), LinkError::Forbidden);
    auth.window = range(8, 42);
    auth.service = "another";
    assert_eq!(denied(&auth), LinkError::Forbidden);
    auth.service = "checkout";
    auth.metric = "rate(x[1m])";
    assert_eq!(denied(&auth), LinkError::InvalidInput);
    auth.metric = "http_requests_total";
    assert_eq!(
        links.resolve(&auth, &pool, 8, 8, Signals::Logs, MAX),
        Err(LinkError::InvalidInput)
    );
    auth.window = TimeRange::inclusive(i64::MIN, i64::MAX).unwrap();
    assert_eq!(
        links.resolve(&auth, &pool, i64::MIN, i64::MAX, Signals::Logs, MAX),
        Err(LinkError::Budget)
    );
}

// Both Pods live throughout [10,20). Only the Service rolls A -> A+C -> C.
fn rolling() -> Capture<'static> {
    let mut shots: Vec<Value> = serde_json::from_slice(PODS).unwrap();
    shots.truncate(2);
    for shot in &mut shots {
        let mut peer = shot["objects"][0].clone();
        peer["metadata"]["name"] = json!("peer");
        peer["metadata"]["uid"] = json!("pod-c");
        peer["status"]["podIP"] = json!("192.0.2.9");
        shot["objects"].as_array_mut().unwrap().push(peer);
        let mut binding = shot["confirmed_bindings"][0].clone();
        binding["metadata"]["name"] = json!("peer");
        binding["metadata"]["uid"] = json!("pod-c");
        shot["confirmed_bindings"]
            .as_array_mut()
            .unwrap()
            .push(binding);
    }
    let mut frames: Vec<Value> = serde_json::from_slice(SERVICES).unwrap();
    let mut first = frames.remove(0);
    first["until_ms"] = json!(13);
    let mut both = first.clone();
    both["from_ms"] = json!(13);
    both["until_ms"] = json!(16);
    let mut other = first["endpoint_slices"][0].clone();
    other["metadata"]["uid"] = json!("slice-c");
    other["metadata"]["name"] = json!("peer-slice");
    let target = &mut other["endpoints"][0];
    target["targetRef"]["uid"] = json!("pod-c");
    target["targetRef"]["name"] = json!("peer");
    target["addresses"] = json!(["192.0.2.9"]);
    let mut last = both.clone();
    last["from_ms"] = json!(16);
    last["until_ms"] = json!(22);
    last["endpoint_slices"] = json!([other]);
    both["endpoint_slices"].as_array_mut().unwrap().push(other);
    Capture::import(
        OWNER,
        &serde_json::to_vec(&[last, first, both]).unwrap(),
        &serde_json::to_vec(&shots).unwrap(),
    )
    .unwrap()
}

#[test]
fn rollout_never_borrows_a_witness_from_another_member_or_interval_and_shares_all_caps() {
    let capture = rolling();
    let links = capture.register(&[TRACES, LOGS]).unwrap();
    let (_root, mut pool) = setup();
    let old = define(&mut pool, OWNER.scope, &[]);
    let peer = define(
        &mut pool,
        OWNER.scope,
        &[("pod", "peer"), ("instance", "192.0.2.9:8080")],
    );
    let (a, c) = (old.series_id, peer.series_id);
    let stale = f64::from_bits(hourwing_promql::STALE_NAN);
    commit(
        &mut pool,
        vec![old, peer],
        &[
            (a, 12, 1.0),
            (a, 14, stale),
            (a, 16, 5.0),
            (c, 12, 3.0),
            (c, 15, 4.0),
            (c, 16, 0.0),
        ],
    );
    let mut auth = grant().unwrap();
    assert_eq!(
        links.resolve(&auth, &pool, 12, 20, Signals::Both, MAX),
        Err(LinkError::Forbidden)
    );
    auth.generations
        .get_mut("service-1")
        .unwrap()
        .insert("pod-c");
    let exact = Budget {
        max_queries: 4,
        max_fanout: 2,
        links: LinkBudget {
            max_samples: 4,
            max_links: 6,
            ..LinkBudget::MAX
        },
        ..MAX
    };
    let read = |pool: &Pool, budget| links.resolve(&auth, pool, 12, 20, Signals::Both, budget);
    let plan = read(&pool, exact).unwrap();
    assert_eq!(
        plan.gaps,
        [Gap {
            from_ms: 13,
            until_ms: 16,
            reason: Reason::NoCommittedSample {
                service_uid: "service-1",
                pod_uid: "pod-a"
            },
        }]
    );
    assert_eq!(plan.conditions.len(), 6);
    for (pair, (pod, window, series, ts)) in plan.conditions.chunks_exact(2).zip([
        ("pod-a", range(12, 13), a, 12),
        ("pod-c", range(13, 16), c, 15),
        ("pod-c", range(16, 20), c, 16),
    ]) {
        for (condition, binding) in pair.iter().zip([LOGS, TRACES]) {
            let link = condition.link;
            assert_eq!(condition.service_uid, "service-1");
            assert_eq!(condition.inferred_via, "endpoint_slice");
            assert_eq!(
                (link.owner, link.pod_uid, link.window, link.binding),
                (OWNER, pod, window, binding)
            );
            assert_eq!(
                (link.confirmed_by.series_id, link.confirmed_by.timestamp_ms),
                (series, ts)
            );
        }
    }
    for low in [
        Budget {
            max_queries: 3,
            ..exact
        },
        Budget {
            max_fanout: 1,
            ..exact
        },
        Budget {
            max_items: 1,
            ..exact
        },
        Budget {
            lookup_bytes: 1,
            ..exact
        },
        Budget {
            links: LinkBudget {
                max_samples: 3,
                ..exact.links
            },
            ..exact
        },
        Budget {
            links: LinkBudget {
                max_links: 5,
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
        assert_eq!(read(&pool, low), Err(LinkError::Budget));
    }

    // A live point in the same placement yet outside a narrower request
    // cannot fill that request. A new same-window sample can.
    let clipped = links
        .resolve(&auth, &pool, 13, 15, Signals::Logs, MAX)
        .unwrap();
    assert!(clipped.conditions.is_empty());
    assert_eq!(clipped.gaps.len(), 2);
    commit(&mut pool, vec![], &[(a, 13, 9.0)]);
    let both = links
        .resolve(&auth, &pool, 13, 16, Signals::Logs, MAX)
        .unwrap();
    assert!(both.gaps.is_empty());
    assert_eq!(both.conditions.len(), 2);
    assert_eq!(both.conditions[0].link.pod_uid, "pod-a");
    assert_eq!(both.conditions[1].link.pod_uid, "pod-c");
    assert!(both
        .conditions
        .iter()
        .all(|c| c.link.window == range(13, 16)));
    let stale_charged = Budget {
        links: LinkBudget {
            max_links: 8,
            ..exact.links
        },
        ..exact
    };
    assert_eq!(read(&pool, stale_charged), Err(LinkError::Budget));
}

#[test]
fn empty_inventory_loss_of_coverage_and_no_matching_series_remain_distinct() {
    let mut frames: Vec<Value> = serde_json::from_slice(SERVICES).unwrap();
    let mut active = frames.remove(0);
    let mut empty = active.clone();
    empty["until_ms"] = json!(12);
    empty["endpoint_slices"][0]["metadata"]["resourceVersion"] = json!("empty");
    empty["endpoint_slices"][0]["endpoints"] = json!([]);
    let mut uncertain = active.clone();
    uncertain["from_ms"] = json!(13);
    uncertain["until_ms"] = json!(15);
    uncertain["endpoint_slices"][0]["metadata"]["resourceVersion"] = json!("uncertain");
    uncertain["endpoint_slices"][0]["endpoints"][0]["targetRef"]["uid"] = json!("no-such-pod");
    active["from_ms"] = json!(15);
    let frames = serde_json::to_vec(&[empty, uncertain, active]).unwrap();
    let capture = Capture::import(OWNER, &frames, PODS).unwrap();
    let links = capture.register(&[LOGS]).unwrap();
    let (_root, mut pool) = setup();
    let auth = grant().unwrap();
    let no_queries = Budget {
        max_queries: 0,
        ..MAX
    };
    let prefix = links
        .resolve(&auth, &pool, 10, 15, Signals::Logs, no_queries)
        .unwrap();
    assert!(prefix.conditions.is_empty());
    assert_eq!(
        prefix.gaps,
        [
            Gap {
                from_ms: 10,
                until_ms: 12,
                reason: Reason::EmptySet {
                    service_uid: "service-1"
                }
            },
            Gap {
                from_ms: 12,
                until_ms: 15,
                reason: Reason::UnknownMembership
            },
        ]
    );

    let defs = [
        ("__name__", "other"),
        ("cluster", "west"),
        ("namespace", "dev"),
        ("uid", "pod-b"),
        ("pod_uid", "pod-b"),
        ("pod", "other"),
        ("instance", "10.96.0.42:80"),
    ]
    .map(|pair| define(&mut pool, OWNER.scope, &[pair]));
    let rows = defs.each_ref().map(|def| (def.series_id, 15, 1.0));
    commit(&mut pool, defs.into(), &rows);
    let foreign = define(&mut pool, ScopeId(3), &[]);
    let id = foreign.series_id;
    commit(&mut pool, vec![foreign], &[(id, 15, 2.0)]);
    let plan = links
        .resolve(&auth, &pool, 10, 20, Signals::Logs, MAX)
        .unwrap();
    assert!(plan.conditions.is_empty());
    assert_eq!(&plan.gaps[..2], &prefix.gaps);
    assert_eq!(
        plan.gaps[2],
        Gap {
            from_ms: 15,
            until_ms: 20,
            reason: Reason::UnresolvedMetric {
                service_uid: "service-1",
                pod_uid: "pod-a"
            }
        }
    );
    let def = define(&mut pool, OWNER.scope, &[]);
    let id = def.series_id;
    commit(
        &mut pool,
        vec![def],
        &[(id, 11, 1.0), (id, 14, 2.0), (id, 16, 3.0)],
    );
    let plan = links
        .resolve(&auth, &pool, 10, 20, Signals::Logs, MAX)
        .unwrap();
    assert_eq!(plan.gaps, prefix.gaps);
    assert_eq!(plan.conditions.len(), 1);
    assert_eq!(plan.conditions[0].link.window, range(15, 20));
    pool.fence_tablet(TABLET, Epoch(2)).unwrap();
    assert_eq!(
        links.resolve(&auth, &pool, 10, 20, Signals::Logs, MAX),
        Err(LinkError::Unavailable)
    );
}

#[test]
fn explicit_contradictory_witness_identity_rejects_even_a_successful_prefix() {
    let capture = Capture::import(OWNER, SERVICES, PODS).unwrap();
    let links = capture.register(&[LOGS]).unwrap();
    for conflicting in [
        ("k8s_pod_uid", "pod-a"),
        ("service_uid", "service-2"),
        ("node_uid", "node-a"),
        ("k8s.node.uid", "node-a"),
        ("k8s_node_uid", "node-a"),
        ("k8s.namespace.name", "dev"),
        ("k8s_namespace_name", "dev"),
    ] {
        let (_root, mut pool) = setup();
        let good = define(&mut pool, OWNER.scope, &[("pod_uid", "pod-a")]);
        let bad = define(&mut pool, OWNER.scope, &[conflicting]);
        let (a, b) = (good.series_id, bad.series_id);
        commit(&mut pool, vec![good, bad], &[(a, 10, 1.0), (b, 30, 2.0)]);
        assert_eq!(
            links.resolve(&grant().unwrap(), &pool, 8, 42, Signals::Logs, MAX),
            Err(LinkError::Forbidden)
        );
    }
}
