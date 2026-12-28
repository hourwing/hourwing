// SPDX-License-Identifier: Apache-2.0
//! Real local WAL, committed staging and selected reads. Membership and
//! Pod placement both come from the existing offline Kubernetes importers.

#![forbid(unsafe_code)]

#[path = "kube_service_metrics/backend_health.rs"]
mod backend_health;
#[path = "kube_service_metrics/latency.rs"]
mod latency;
#[path = "../examples/kube_service_metrics/metrics.rs"]
pub mod metrics;
#[path = "kube_service_metrics/watch.rs"]
mod watch;

use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::series::entity::EntityScope;
use hourwing_tablet_contract::{
    CanonicalLabel, CoverageManifest, Epoch, NodeWriteBatch, OriginSeq, ReadWatermark, SampleValue,
    ScopeGroupId, ScopeId, SeriesDef, SeriesId, SimClock, SimStepEngine, SlotId, SlotRange,
    SubBatchId, TabletId, TabletRegistration, TabletRole, TabletSeq, TabletStorageEngine,
    TabletWriteSubBatch, TimeRange,
};
use hourwing_tablet_store::{PersistentTabletPool, TabletPoolConfig};
use metrics::{Backend, Budget, Error, Evidence, Grant, Members, Report, ServiceMetrics};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

type Pool = PersistentTabletPool<RealFs, SimClock>;
const TABLET: TabletId = TabletId(1);
const OWNER: EntityScope<'static> = EntityScope {
    scope: ScopeId(2),
    cluster: Some("east"),
    namespace: "prod",
};
const SERVICES: &[u8] = include_bytes!("../examples/kube_service_history/history.json");
const PODS: &[u8] = include_bytes!("../examples/kube_entity_history/snapshots.json");
const METRIC: &str = "http_requests_total";
const MAX: Budget = Budget::MAX;

fn grant() -> Grant<'static> {
    Grant {
        owner: OWNER,
        tablet: TABLET,
        window: TimeRange::half_open(8, 42).unwrap(),
        service: "checkout",
        tcp_vip: "10.96.0.42:80".parse().unwrap(),
        generations: BTreeMap::from([("service-1", BTreeSet::from(["pod-a", "pod-b"]))]),
        metric: METRIC,
    }
}

fn open(root: &Path) -> Pool {
    Pool::open(
        RealFs::default(),
        root,
        Arc::new(SimClock::new(1)),
        TabletPoolConfig::default(),
    )
    .unwrap()
}

fn setup() -> (tempfile::TempDir, Pool) {
    let root = tempfile::tempdir().unwrap();
    let mut pool = open(root.path());
    let slots = SlotRange::new(0, 127).unwrap();
    let group = ScopeGroupId::SHARED;
    pool.register_tablet(TabletRegistration::standard(
        group,
        TABLET,
        slots,
        Epoch::FIRST,
        TabletRole::Primary,
        CoverageManifest::new_full(group, TABLET, slots, Epoch::FIRST),
    ))
    .unwrap();
    (root, pool)
}

fn define(pool: &mut Pool, scope: ScopeId, extra: &[(&str, &str)]) -> SeriesDef {
    let mut labels = BTreeMap::from([
        ("__name__", METRIC),
        ("cluster", "east"),
        ("namespace", "prod"),
        ("pod", "checkout-pod"),
        ("instance", "192.0.2.8:8080"),
        ("private", "do-not-export"),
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

fn write(pool: &mut Pool, defs: Vec<SeriesDef>, points: &[(SeriesId, i64, f64)], commit: bool) {
    let seq = pool.tablet_fence_state(TABLET).unwrap().durable_seq.0 + 1;
    let result = pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TABLET,
            epoch: Epoch::FIRST,
            scope_id: defs.first().map_or(OWNER.scope, |def| def.scope_id),
            sub_batch_id: SubBatchId(seq.into()),
            payload_sha256: [seq as u8; 32],
            series_defs: defs,
            samples: points
                .iter()
                .map(|&(id, ms, v)| (id, ms, SampleValue::Float(v)))
                .collect(),
            exemplars: vec![],
        }],
    });
    assert!(matches!(result.results.as_slice(), [Ok(_)]), "{result:?}");
    if commit {
        pool.advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq(seq))
            .unwrap();
    }
}

fn known<'r, 'a>(report: &'r Report<'a>, ms: i64, uid: &str) -> &'r [Backend<'a>] {
    let Some(Members::Known {
        service_uid,
        inferred_via,
        backends,
    }) = report.at(ms)
    else {
        panic!("expected certified membership at {ms}");
    };
    assert_eq!(*service_uid, uid);
    assert_eq!(*inferred_via, "endpoint_slice");
    backends
}

fn recreated() -> ServiceMetrics<'static> {
    let mut frames: Vec<Value> = serde_json::from_slice(SERVICES).unwrap();
    frames[1]["services"][0]["metadata"]["uid"] = json!("service-2");
    let meta = &mut frames[1]["endpoint_slices"][0]["metadata"];
    meta["uid"] = json!("new-slice");
    meta["ownerReferences"][0]["uid"] = json!("service-2");
    ServiceMetrics::import(OWNER, &serde_json::to_vec(&frames).unwrap(), PODS).unwrap()
}

#[test]
fn service_recreation_and_address_reuse_follow_original_time_through_reopen() {
    let source = recreated();
    let mut auth = grant();
    auth.generations
        .insert("service-2", BTreeSet::from(["pod-b"]));
    let (root, mut pool) = setup();
    let shared = define(&mut pool, OWNER.scope, &[]);
    let replica = define(&mut pool, OWNER.scope, &[("replica", "second")]);
    let (id, copy) = (shared.series_id, replica.series_id);
    // A single physical series outlives both Pod and Service UIDs.
    let mut points: Vec<_> = [9, 10, 19, 20, 24, 29, 30, 39, 40]
        .into_iter()
        .map(|t| (id, t, t as f64))
        .collect();
    points.push((copy, 19, 119.0));
    write(&mut pool, vec![shared, replica], &points, true);
    let stale = f64::from_bits(hourwing_promql::STALE_NAN);
    write(
        &mut pool,
        vec![],
        &[(id, 19, stale), (id, 30, 0.0), (id, 31, 1.0)],
        false,
    );

    let read = |pool: &Pool| source.read(&auth, pool, 8, 42, MAX).unwrap();
    let before = read(&pool);
    assert_eq!(
        before.watermark,
        ReadWatermark::new(Epoch::FIRST, TabletSeq::FIRST)
    );
    assert_eq!(before.at(7), None);
    assert_eq!(before.at(42), None);
    let bounds: Vec<_> = before
        .segments
        .iter()
        .map(|s| (s.from_ms, s.until_ms))
        .collect();
    assert_eq!(bounds, [(8, 10), (10, 20), (20, 30), (30, 40), (40, 42)]);
    for ms in 8..42 {
        let (service, pod) = match ms {
            10..=19 => ("service-1", "pod-a"),
            30..=39 => ("service-2", "pod-b"),
            _ => {
                assert_eq!(before.at(ms), Some(&Members::Unknown));
                continue;
            }
        };
        let backends = known(&before, ms, service);
        assert_eq!(backends.len(), 1);
        assert_eq!(backends[0].pod_uid, pod);
        let rows: Vec<_> = backends[0]
            .at(ms)
            .iter()
            .map(|p| {
                assert!(p.origin.is_visible_at(before.watermark));
                (p.series_id, p.timestamp_ms, p.value)
            })
            .collect();
        let expected = match ms {
            19 => vec![(id, 19, 19.0), (copy, 19, 119.0)],
            10 | 30 | 39 => vec![(id, ms, ms as f64)],
            _ => vec![],
        };
        assert_eq!(rows, expected);
    }

    pool.advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq(2))
        .unwrap();
    let after = read(&pool);
    assert_eq!(after.watermark.committed_seq, TabletSeq(2));
    let old = known(&after, 19, "service-1")[0].at(19);
    assert_eq!(old.len(), 1);
    assert_eq!(old[0].series_id, copy);
    let new = &known(&after, 30, "service-2")[0];
    assert_eq!(new.at(30)[0].value, 0.0);
    assert_eq!(new.at(30)[0].origin.tablet_seq, 2);
    assert_eq!(new.at(31)[0].value, 1.0);
    let one = source.read(&auth, &pool, 30, 31, MAX).unwrap();
    assert_eq!(known(&one, 30, "service-2")[0].at(30), new.at(30));
    assert_eq!(one.at(31), None);
    let parts = pool.sim_step_checkpoint_l0().unwrap();
    assert!(!parts.is_empty());
    assert_eq!(read(&pool), after);
    for part in parts {
        pool.sim_step_compact_l0_to_l1(part.part_id).unwrap();
    }
    drop(pool);
    assert_eq!(read(&open(root.path())), after);
}

// The peer shares the controller chain but has a separate confirmed binding.
// Both placements cover [10,20). Only the Service rolls from A to A+C to C.
fn rolling() -> ServiceMetrics<'static> {
    let mut shots: Vec<Value> = serde_json::from_slice(PODS).unwrap();
    shots.truncate(2);
    for shot in &mut shots {
        let mut pod = shot["objects"][0].clone();
        pod["metadata"]["name"] = json!("peer");
        pod["metadata"]["uid"] = json!("pod-c");
        pod["metadata"]["resourceVersion"] = json!("peer-rv");
        pod["status"]["podIP"] = json!("192.0.2.9");
        shot["objects"].as_array_mut().unwrap().push(pod);
        let mut binding = shot["confirmed_bindings"][0].clone();
        binding["metadata"]["name"] = json!("peer");
        binding["metadata"]["uid"] = json!("pod-c");
        shot["confirmed_bindings"]
            .as_array_mut()
            .unwrap()
            .push(binding);
    }
    let mut frames: Vec<Value> = serde_json::from_slice(SERVICES).unwrap();
    let mut before = frames.remove(0);
    before["until_ms"] = json!(13);
    let mut during = before.clone();
    during["from_ms"] = json!(13);
    during["until_ms"] = json!(16);
    let mut peer = before["endpoint_slices"][0].clone();
    peer["metadata"]["name"] = json!("peer-slice");
    peer["metadata"]["uid"] = json!("slice-c");
    let endpoint = &mut peer["endpoints"][0];
    endpoint["addresses"] = json!(["192.0.2.9"]);
    endpoint["targetRef"]["name"] = json!("peer");
    endpoint["targetRef"]["uid"] = json!("pod-c");
    let mut after = during.clone();
    after["from_ms"] = json!(16);
    after["until_ms"] = json!(22);
    after["endpoint_slices"] = json!([peer]);
    during["endpoint_slices"].as_array_mut().unwrap().push(peer);
    ServiceMetrics::import(
        OWNER,
        &serde_json::to_vec(&[after, before, during]).unwrap(),
        &serde_json::to_vec(&shots).unwrap(),
    )
    .unwrap()
}

#[test]
fn simultaneous_members_are_independent_and_each_query_is_clipped_to_the_rollout() {
    let source = rolling();
    let mut auth = grant();
    auth.generations
        .get_mut("service-1")
        .unwrap()
        .insert("pod-c");
    let (_root, mut pool) = setup();
    let first = define(&mut pool, OWNER.scope, &[]);
    let other = define(
        &mut pool,
        OWNER.scope,
        &[("pod", "peer"), ("instance", "192.0.2.9:8080")],
    );
    let (a, c) = (first.series_id, other.series_id);
    write(
        &mut pool,
        vec![first, other],
        &[
            (a, 11, 111.0),
            (a, 12, 12.0),
            (a, 13, 13.0),
            (a, 15, 15.0),
            (a, 16, 116.0),
            (c, 12, 212.0),
            (c, 15, 25.0),
            (c, 16, 0.0),
            (c, 19, 29.0),
            (c, 20, 220.0),
        ],
        true,
    );
    // Exactly four member windows and six winners. Even one leaked sample
    // from a valid Pod outside its Service interval would exceed this budget.
    let exact = Budget {
        max_endpoints: 2,
        max_queries: 4,
        max_points: 6,
        ..MAX
    };
    let out = source.read(&auth, &pool, 12, 21, exact).unwrap();
    let at = |ms| known(&out, ms, "service-1");
    assert_eq!(at(12).len(), 1);
    assert_eq!(at(12)[0].pod_uid, "pod-a");
    assert_eq!(at(12)[0].at(12)[0].value, 12.0);
    let both = at(15);
    assert_eq!(both.len(), 2);
    assert_eq!((both[0].pod_uid, both[1].pod_uid), ("pod-a", "pod-c"));
    assert_eq!(both[0].at(13)[0].value, 13.0);
    assert!(both[1].at(13).is_empty());
    assert_eq!(
        (both[0].at(15)[0].series_id, both[0].at(15)[0].value),
        (a, 15.0)
    );
    assert_eq!(
        (both[1].at(15)[0].series_id, both[1].at(15)[0].value),
        (c, 25.0)
    );
    assert_eq!(at(16).len(), 1);
    assert_eq!(at(16)[0].pod_uid, "pod-c");
    assert_eq!(at(16)[0].at(16)[0].value, 0.0);
    assert_eq!(at(19)[0].at(19)[0].value, 29.0);
    assert_eq!(out.at(20), Some(&Members::Unknown));

    let one = source.read(&auth, &pool, 13, 14, MAX).unwrap();
    let peer = &known(&one, 13, "service-1")[1];
    assert_eq!(peer.evidence, Evidence::Missing);
    let json = serde_json::to_value(&one).unwrap();
    assert_eq!(
        json["segments"][0]["backends"][1],
        json!({"pod_uid":"pod-c", "evidence":"missing"})
    );
    assert_eq!(json["segments"][0]["inferred_via"], "endpoint_slice");
    assert!(!json.to_string().contains("do-not-export"));

    for low in [
        Budget {
            max_endpoints: 1,
            ..MAX
        },
        Budget {
            max_queries: 3,
            ..MAX
        },
        Budget {
            max_points: 5,
            ..MAX
        },
        Budget {
            max_bytes: 1,
            ..MAX
        },
        Budget {
            timeout: Duration::ZERO,
            ..MAX
        },
    ] {
        assert_eq!(source.read(&auth, &pool, 12, 21, low), Err(Error::Budget));
    }
    assert_eq!(
        source.read(&grant(), &pool, 12, 21, MAX),
        Err(Error::Forbidden)
    );
}

#[test]
fn empty_inventory_watch_gap_missing_series_and_stale_winner_stay_distinct() {
    let mut frames: Vec<Value> = serde_json::from_slice(SERVICES).unwrap();
    let mut active = frames.remove(0);
    let mut empty = active.clone();
    empty["until_ms"] = json!(14);
    empty["endpoint_slices"][0]["endpoints"] = json!([]);
    empty["endpoint_slices"][0]["metadata"]["resourceVersion"] = json!("empty");
    active["from_ms"] = json!(16);
    let input = serde_json::to_vec(&[empty, active]).unwrap();
    let source = ServiceMetrics::import(OWNER, &input, PODS).unwrap();
    let auth = grant();
    let (_root, mut pool) = setup();
    let none = Budget {
        max_queries: 0,
        ..MAX
    };
    let no_pins = source.read(&auth, &pool, 10, 16, none).unwrap();
    assert!(known(&no_pins, 13, "service-1").is_empty());
    assert_eq!(no_pins.at(14), Some(&Members::Unknown));
    assert_eq!(no_pins.at(15), Some(&Members::Unknown));
    let no_series = source.read(&auth, &pool, 16, 20, MAX).unwrap();
    assert_eq!(
        known(&no_series, 16, "service-1")[0].evidence,
        Evidence::Missing
    );

    let def = define(&mut pool, OWNER.scope, &[]);
    let id = def.series_id;
    let stale = f64::from_bits(hourwing_promql::STALE_NAN);
    write(
        &mut pool,
        vec![def],
        &[(id, 11, 5.0), (id, 14, 6.0), (id, 16, 8.0)],
        true,
    );
    write(&mut pool, vec![], &[(id, 16, stale)], true);
    let out = source
        .read(
            &auth,
            &pool,
            10,
            20,
            Budget {
                max_points: 1,
                ..MAX
            },
        )
        .unwrap();
    assert!(known(&out, 11, "service-1").is_empty());
    assert_eq!(out.at(14), Some(&Members::Unknown));
    assert_eq!(known(&out, 16, "service-1")[0].evidence, Evidence::Missing);
    let zero = Budget {
        max_points: 0,
        ..MAX
    };
    assert_eq!(source.read(&auth, &pool, 16, 20, zero), Err(Error::Budget));
}

#[test]
fn a_fenced_tablet_cannot_masquerade_as_a_backend_with_no_samples() {
    let source = ServiceMetrics::import(OWNER, SERVICES, PODS).unwrap();
    let (_root, mut pool) = setup();
    let def = define(&mut pool, OWNER.scope, &[]);
    let id = def.series_id;
    write(&mut pool, vec![def], &[(id, 12, 1.0)], true);
    let before = source.read(&grant(), &pool, 12, 13, MAX).unwrap();
    assert_eq!(known(&before, 12, "service-1")[0].at(12)[0].series_id, id);
    pool.fence_tablet(TABLET, Epoch(2)).unwrap();
    assert_eq!(
        source.read(&grant(), &pool, 12, 13, MAX),
        Err(Error::Unavailable)
    );
}

#[test]
fn grants_are_per_generation_and_checked_in_full_before_any_pin() {
    let source = recreated();
    let (_root, pool) = setup();
    // An unreachable tablet distinguishes preflight denial from a late
    // error after reading an authorized prefix.
    let mut auth = Grant {
        tablet: TabletId(99),
        ..grant()
    };
    let read = |g: &Grant<'_>| source.read(g, &pool, 8, 42, MAX).unwrap_err();
    assert_eq!(read(&auth), Error::Forbidden);
    auth.generations
        .insert("service-2", BTreeSet::from(["pod-a"]));
    assert_eq!(read(&auth), Error::Forbidden);
    auth.generations
        .insert("service-2", BTreeSet::from(["pod-b"]));
    assert_eq!(read(&auth), Error::Unavailable);
    auth.service = "different";
    assert_eq!(read(&auth), Error::Forbidden);
    auth.service = "checkout";
    auth.window = TimeRange::half_open(8, 41).unwrap();
    assert_eq!(read(&auth), Error::Forbidden);
    auth.window = grant().window;
    for foreign in [
        EntityScope {
            scope: ScopeId(3),
            ..OWNER
        },
        EntityScope {
            namespace: "dev",
            ..OWNER
        },
        EntityScope {
            cluster: Some("west"),
            ..OWNER
        },
    ] {
        auth.owner = foreign;
        assert_eq!(read(&auth), Error::Forbidden);
        assert!(matches!(
            ServiceMetrics::import(foreign, SERVICES, PODS),
            Err(Error::Forbidden)
        ));
    }

    let mut shots: Vec<Value> = serde_json::from_slice(PODS).unwrap();
    shots[1]["scope"] = json!(3);
    assert!(matches!(
        ServiceMetrics::import(OWNER, SERVICES, &serde_json::to_vec(&shots).unwrap()),
        Err(Error::Forbidden)
    ));
    auth.owner = OWNER;
    auth.window = TimeRange::inclusive(i64::MIN, i64::MAX).unwrap();
    assert_eq!(
        source.read(&auth, &pool, i64::MIN, i64::MAX, MAX),
        Err(Error::Budget)
    );
    assert_eq!(
        source.read(&auth, &pool, 8, 8, MAX),
        Err(Error::InvalidInput)
    );
    for metric in ["", ".*", "rate(x[5m])", "1invalid"] {
        auth.metric = metric;
        assert_eq!(read(&auth), Error::InvalidInput);
    }
}

#[test]
fn watch_checks_each_node_and_namespace_alias_against_the_sample_path() {
    use metrics::watch::{Capture, Limits, Source};

    let services = Capture {
        source: Source {
            owner: OWNER,
            issuer: "local",
        },
        sample_clock: "tablet-clock",
        bytes: include_bytes!("../examples/kube_service_watch/capture.json"),
    };
    let pods = Capture {
        bytes: include_bytes!("../examples/kube_entity_watch/capture.json"),
        ..services
    };
    let source = ServiceMetrics::import_watch(services, pods, Limits::MAX).unwrap();
    let auth = Grant {
        generations: BTreeMap::from([("svc-a", BTreeSet::from(["pod-a"]))]),
        ..grant()
    };
    for (key, alias, value) in [
        ("k8s.node.uid", "k8s_node_uid", "node-a"),
        ("k8s_node_uid", "k8s.node.uid", "node-a"),
        ("k8s.namespace.name", "k8s_namespace_name", "prod"),
        ("k8s_namespace_name", "k8s.namespace.name", "prod"),
    ] {
        let (_root, mut pool) = setup();
        let defs = vec![
            define(&mut pool, OWNER.scope, &[]),
            define(&mut pool, OWNER.scope, &[(key, value), (alias, value)]),
            define(&mut pool, OWNER.scope, &[(key, "wrong")]),
            define(&mut pool, OWNER.scope, &[(key, "wrong"), (alias, value)]),
        ];
        let rows: Vec<_> = (16..)
            .zip(&defs)
            .map(|(ms, def)| (def.series_id, ms, 1.0))
            .collect();
        write(&mut pool, defs, &rows, true);
        let read = |ms| source.read(&auth, &pool, ms, ms + 1, MAX);
        for &(id, ms, _) in &rows[..2] {
            let report = read(ms).unwrap();
            let [point] = known(&report, ms, "svc-a")[0].at(ms) else {
                panic!("expected one witness for {key} at {ms}");
            };
            assert_eq!(point.series_id, id);
        }
        for ms in [18, 19] {
            assert_eq!(read(ms), Err(Error::Forbidden), "{key} at {ms}");
        }
    }
}

#[test]
fn shared_tablet_filters_tenant_issuer_metric_uid_and_vip_only_series() {
    let source = ServiceMetrics::import(OWNER, SERVICES, PODS).unwrap();
    let (_root, mut pool) = setup();
    let scope = OWNER.scope;
    let valid = define(&mut pool, scope, &[]);
    let id = valid.series_id;
    let defs = vec![
        valid,
        define(&mut pool, scope, &[("cluster", "west")]),
        define(&mut pool, scope, &[("namespace", "dev")]),
        define(&mut pool, scope, &[("__name__", "private_metric")]),
        define(&mut pool, scope, &[("pod", "another")]),
        define(&mut pool, scope, &[("uid", "pod-b")]),
        define(&mut pool, scope, &[("pod_uid", "pod-b")]),
        define(&mut pool, scope, &[("instance", "10.96.0.42:80")]),
    ];
    let points: Vec<_> = defs
        .iter()
        .enumerate()
        .map(|(i, def)| (def.series_id, 12, i as f64))
        .collect();
    write(&mut pool, defs, &points, true);
    let foreign = define(&mut pool, ScopeId(3), &[]);
    let other = foreign.series_id;
    write(&mut pool, vec![foreign], &[(other, 12, 777.0)], true);
    let budget = Budget {
        max_points: 1,
        ..MAX
    };
    let out = source.read(&grant(), &pool, 10, 20, budget).unwrap();
    let samples = known(&out, 12, "service-1")[0].at(12);
    assert_eq!(samples.len(), 1);
    assert_eq!((samples[0].series_id, samples[0].value), (id, 0.0));

    // An extra explicit UID may corroborate the certified path, never
    // redirect the sample or return the successful first series as a prefix.
    let conflict = define(&mut pool, scope, &[("k8s_pod_uid", "pod-b")]);
    let bad = conflict.series_id;
    write(&mut pool, vec![conflict], &[(bad, 13, 888.0)], true);
    assert_eq!(
        source.read(&grant(), &pool, 10, 20, MAX),
        Err(Error::Forbidden)
    );
}
