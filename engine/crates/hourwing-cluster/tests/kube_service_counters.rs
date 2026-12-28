// SPDX-License-Identifier: Apache-2.0
//! Offline Service DataLink on real local storage, including committed LWW
//! winners, a checkpoint and recovery. Only observation inputs are fixtures.

#![forbid(unsafe_code)]

#[path = "../examples/kube_service_metrics/metrics.rs"]
pub mod metrics;
#[path = "kube_service_counters/starts.rs"]
mod starts;

use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::series::entity::EntityScope;
use hourwing_tablet_contract::{
    CanonicalLabel, CoverageManifest, Epoch, NodeWriteBatch, OriginSeq, ReadWatermark, SampleValue,
    ScopeGroupId, ScopeId, SeriesDef, SeriesId, SimClock, SimStepEngine, SlotId, SlotRange,
    SubBatchId, TabletId, TabletRegistration, TabletRole, TabletSeq, TabletStorageEngine,
    TabletWriteSubBatch, TimeRange,
};
use hourwing_tablet_store::{PersistentTabletPool, TabletPoolConfig};
use metrics::counters::{CounterLink, CounterReport, Gap, Observation, SampledChange, Source};
use metrics::{Budget, Error, Evidence, Grant, Members, Point, Report, ServiceMetrics};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

type Pool = PersistentTabletPool<RealFs, SimClock>;
type Row = (SeriesId, i64, f64);
const TABLET: TabletId = TabletId(1);
const OWNER: EntityScope<'static> = EntityScope {
    scope: ScopeId(2),
    cluster: Some("east"),
    namespace: "prod",
};
const SERVICES: &[u8] = include_bytes!("../examples/kube_service_history/history.json");
const PODS: &[u8] = include_bytes!("../examples/kube_entity_history/snapshots.json");
const REQUESTS: &str = "http_requests_total";
const ERRORS: &str = "http_errors_total";
const MAX: Budget = Budget::MAX;

fn open(path: &Path) -> Pool {
    Pool::open(
        RealFs::default(),
        path,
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

fn define(pool: &mut Pool, metric: &str, extra: &[(&str, &str)]) -> SeriesDef {
    let mut labels = BTreeMap::from([
        ("__name__", metric),
        ("cluster", "east"),
        ("namespace", "prod"),
        ("pod", "checkout-pod"),
        ("instance", "192.0.2.8:8080"),
        ("pod_uid", "pod-a"),
        ("service_uid", "service-1"),
        ("counter_run", "run-a"),
        ("private", "do-not-export"),
    ]);
    for &(name, value) in extra {
        if value.is_empty() {
            labels.remove(name);
        } else {
            labels.insert(name, value);
        }
    }
    let labels = labels
        .into_iter()
        .map(|(k, v)| CanonicalLabel::new(k, v).unwrap())
        .collect();
    let (def, fresh) = pool
        .allocate_series(TABLET, OWNER.scope, SlotId(1), labels, OriginSeq::ZERO)
        .unwrap();
    assert!(fresh);
    def
}

fn pair(
    pool: &mut Pool,
    labels: &[(&str, &str)],
    error_only: &[(&str, &str)],
) -> (Vec<SeriesDef>, Source<'static>) {
    let total = define(pool, REQUESTS, labels);
    let failed = define(pool, ERRORS, &[labels, error_only].concat());
    let source = Source {
        requests: total.series_id,
        errors: failed.series_id,
        incarnation: ("counter_run", "run-a"),
    };
    (vec![total, failed], source)
}

fn write(pool: &mut Pool, defs: Vec<SeriesDef>, rows: &[Row], commit: bool) -> TabletSeq {
    let seq = pool.tablet_fence_state(TABLET).unwrap().durable_seq.0 + 1;
    let mut result = pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TABLET,
            epoch: Epoch::FIRST,
            scope_id: OWNER.scope,
            sub_batch_id: SubBatchId(seq.into()),
            payload_sha256: [seq as u8; 32],
            series_defs: defs,
            samples: rows
                .iter()
                .map(|&(id, ms, v)| (id, ms, SampleValue::Float(v)))
                .collect(),
            exemplars: vec![],
        }],
    });
    let ack = result.results.pop().unwrap().unwrap();
    let seq = ack.receipt.tablet_seq;
    if commit {
        pool.advance_committed_seq(TABLET, Epoch::FIRST, seq)
            .unwrap();
    }
    seq
}

fn samples(source: Source<'_>, values: &[(i64, f64, f64)]) -> Vec<Row> {
    values
        .iter()
        .flat_map(|&(ms, total, failed)| {
            [(source.requests, ms, total), (source.errors, ms, failed)]
        })
        .collect()
}

fn grant(metric: &'static str) -> Grant<'static> {
    Grant {
        owner: OWNER,
        tablet: TABLET,
        window: TimeRange::half_open(8, 42).unwrap(),
        service: "checkout",
        tcp_vip: "10.96.0.42:80".parse().unwrap(),
        generations: BTreeMap::from([
            ("service-1", BTreeSet::from(["pod-a", "pod-c"])),
            ("service-2", BTreeSet::from(["pod-b"])),
        ]),
        metric,
    }
}

fn link(source: Source<'static>) -> CounterLink<'static> {
    CounterLink {
        owner: OWNER,
        tablet: TABLET,
        requests: REQUESTS,
        errors: ERRORS,
        period_ms: 2,
        phase_ms: 0,
        sources: BTreeMap::from([(("service-1", "pod-a"), source)]),
    }
}

fn read<'a>(
    history: &'a ServiceMetrics<'_>,
    pool: &Pool,
    link: &CounterLink<'_>,
    from: i64,
    until: i64,
    budget: Budget,
) -> Result<CounterReport<'a>, Error> {
    history.read_counters(
        link,
        [&grant(REQUESTS), &grant(ERRORS)],
        pool,
        from,
        until,
        budget,
    )
}

fn raw<'a>(report: &'a Report<'_>, ms: i64, uid: &str) -> &'a [Point] {
    let Some(Members::Known {
        inferred_via,
        backends,
        ..
    }) = report.at(ms)
    else {
        panic!("no membership at {ms}");
    };
    assert_eq!(*inferred_via, "endpoint_slice");
    backends.iter().find(|b| b.pod_uid == uid).unwrap().at(ms)
}

// A for [10,13), A+C for [13,16), then C until Pod coverage ends at 20.
fn rollout() -> ServiceMetrics<'static> {
    let mut pods: Vec<Value> = serde_json::from_slice(PODS).unwrap();
    pods.truncate(2);
    for shot in &mut pods {
        let mut peer = shot["objects"][0].clone();
        peer["metadata"]["name"] = json!("peer");
        peer["metadata"]["uid"] = json!("pod-c");
        peer["metadata"]["resourceVersion"] = json!("rv-c");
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
    let mut before = frames.remove(0);
    before["until_ms"] = json!(13);
    let mut both = before.clone();
    both["from_ms"] = json!(13);
    both["until_ms"] = json!(16);
    let slice = &mut both["endpoint_slices"][0];
    slice["metadata"]["resourceVersion"] = json!("both");
    let mut peer = slice["endpoints"][0].clone();
    peer["addresses"] = json!(["192.0.2.9"]);
    peer["targetRef"]["name"] = json!("peer");
    peer["targetRef"]["uid"] = json!("pod-c");
    slice["endpoints"]
        .as_array_mut()
        .unwrap()
        .push(peer.clone());
    let mut after = before.clone();
    after["from_ms"] = json!(16);
    after["until_ms"] = json!(22);
    after["endpoint_slices"][0]["metadata"]["resourceVersion"] = json!("last");
    after["endpoint_slices"][0]["endpoints"] = json!([peer]);
    ServiceMetrics::import(
        OWNER,
        &serde_json::to_vec(&[after, before, both]).unwrap(),
        &serde_json::to_vec(&pods).unwrap(),
    )
    .unwrap()
}

#[test]
fn each_actual_member_window_uses_the_same_committed_pool_and_shared_budget() {
    let history = rollout();
    let (root, mut pool) = setup();
    let (mut defs, a) = pair(&mut pool, &[], &[]);
    let (more, mut c) = pair(
        &mut pool,
        &[
            ("pod", "peer"),
            ("pod_uid", "pod-c"),
            ("counter_run", "run-c"),
            ("instance", "192.0.2.9:8080"),
        ],
        &[],
    );
    defs.extend(more);
    c.incarnation = ("counter_run", "run-c");
    let mut spec = link(a);
    spec.period_ms = 1;
    spec.sources.insert(("service-1", "pod-c"), c);

    // Both producers also report outside their membership intervals.
    let mut rows = Vec::new();
    for ms in 9..=20 {
        let v = ms as f64;
        rows.extend(samples(a, &[(ms, 10.0 * v, v)]));
        rows.extend(samples(c, &[(ms, 4.0 * v, v)]));
    }
    let first = write(&mut pool, defs, &rows, true);
    let exact = Budget {
        max_endpoints: 2,
        max_queries: 12,
        max_points: 52,
        ..MAX
    };
    let query = |pool: &Pool, budget| read(&history, pool, &spec, 9, 21, budget);
    let report = query(&pool, exact).unwrap();
    assert_eq!(
        report.requests.watermark,
        ReadWatermark::new(Epoch::FIRST, first)
    );
    assert_eq!(report.requests.watermark, report.errors.watermark);
    assert_eq!(report.requests.at(9), Some(&Members::Unknown));
    assert_eq!(report.errors.at(20), Some(&Members::Unknown));
    let expected = [
        ("pod-a", 10, 13, 10),
        ("pod-a", 13, 16, 10),
        ("pod-c", 13, 16, 4),
        ("pod-c", 16, 20, 4),
    ];
    assert_eq!(report.intervals.len(), expected.len());
    for (row, (uid, from, until, scale)) in report.intervals.iter().zip(expected) {
        assert_eq!(
            (row.service_uid, row.pod_uid, row.from_ms, row.until_ms),
            ("service-1", uid, from, until)
        );
        let elapsed = (until - from - 1) as u64;
        assert_eq!(
            row.observation,
            Observation::Sampled(SampledChange {
                first_ms: from,
                last_ms: until - 1,
                request_delta: elapsed * scale,
                error_delta: elapsed,
                requests_per_second: scale as f64 * 1000.0,
                error_ratio: 1.0 / scale as f64,
            })
        );
        let source = spec.sources[&("service-1", uid)];
        for ms in from..until {
            let total = raw(&report.requests, ms, uid);
            let failed = raw(&report.errors, ms, uid);
            assert_eq!((total.len(), failed.len()), (1, 1));
            assert_eq!(
                (total[0].series_id, total[0].value),
                (source.requests, ms as f64 * scale as f64)
            );
            assert_eq!(
                (failed[0].series_id, failed[0].value),
                (source.errors, ms as f64)
            );
            assert!(total[0].origin.is_visible_at(report.requests.watermark));
            assert!(failed[0].origin.is_visible_at(report.errors.watermark));
        }
    }
    for small in [
        Budget {
            max_endpoints: 1,
            ..exact
        },
        Budget {
            max_queries: 11,
            ..exact
        },
        Budget {
            max_points: 51,
            ..exact
        },
        Budget {
            max_bytes: 1,
            ..exact
        },
        Budget {
            timeout: Duration::ZERO,
            ..exact
        },
    ] {
        assert_eq!(query(&pool, small), Err(Error::Budget));
    }
    let encoded = serde_json::to_value(&report).unwrap();
    assert!(encoded.get("error_ratio").is_none());
    assert!(!encoded.to_string().contains("do-not-export"));

    // A later uncommitted numerator must be invisible on all three pins.
    let pending = write(&mut pool, vec![], &[(a.errors, 15, 1000.0)], false);
    assert_eq!(query(&pool, exact).unwrap(), report);
    pool.advance_committed_seq(TABLET, Epoch::FIRST, pending)
        .unwrap();
    let after = query(&pool, exact).unwrap();
    assert_eq!(after.requests.watermark.committed_seq, pending);
    assert_eq!(after.errors.watermark, after.requests.watermark);
    assert_eq!(
        after.intervals[1].observation,
        Observation::Gap(Gap::ExcessErrors)
    );
    assert_eq!(raw(&after.errors, 15, "pod-a")[0].value, 1000.0);
    assert_eq!(after.intervals[2..], report.intervals[2..]);
    assert!(!pool.sim_step_checkpoint_l0().unwrap().is_empty());
    drop(pool);
    assert_eq!(query(&open(root.path()), exact).unwrap(), after);
}

fn recreated() -> ServiceMetrics<'static> {
    let mut frames: Vec<Value> = serde_json::from_slice(SERVICES).unwrap();
    frames[1]["services"][0]["metadata"]["uid"] = json!("service-2");
    let meta = &mut frames[1]["endpoint_slices"][0]["metadata"];
    meta["ownerReferences"][0]["uid"] = json!("service-2");
    meta["uid"] = json!("slice-2");
    ServiceMetrics::import(OWNER, &serde_json::to_vec(&frames).unwrap(), PODS).unwrap()
}

#[test]
fn reused_vip_pod_name_and_ip_do_not_bridge_service_generations_or_gaps() {
    let history = recreated();
    let (_root, mut pool) = setup();
    let (mut defs, a) = pair(&mut pool, &[], &[]);
    let (more, mut b) = pair(
        &mut pool,
        &[
            ("pod_uid", "pod-b"),
            ("service_uid", "service-2"),
            ("counter_run", "run-b"),
        ],
        &[],
    );
    defs.extend(more);
    b.incarnation = ("counter_run", "run-b");
    let mut spec = link(a);
    spec.period_ms = 5;
    let mut rows = samples(
        a,
        &[
            (10, 100.0, 1.0),
            (15, 120.0, 3.0),
            (20, 200.0, 10.0),
            (30, 300.0, 40.0),
        ],
    );
    rows.extend(samples(
        b,
        &[
            (15, 0.0, 0.0),
            (25, 1.0, 1.0),
            (30, 2.0, 1.0),
            (35, 7.0, 1.0),
        ],
    ));
    write(&mut pool, defs, &rows, true);

    let out = read(&history, &pool, &spec, 8, 42, MAX).unwrap();
    assert_eq!(out.intervals.len(), 2);
    assert_eq!(out.intervals[0].service_uid, "service-1");
    assert_eq!(out.intervals[1].service_uid, "service-2");
    assert_eq!(
        out.intervals[1].observation,
        Observation::Gap(Gap::Unregistered)
    );
    assert_eq!(raw(&out.requests, 30, "pod-b")[0].series_id, b.requests);
    assert_eq!(raw(&out.errors, 30, "pod-b")[0].series_id, b.errors);
    for ms in 20..30 {
        assert_eq!(out.requests.at(ms), Some(&Members::Unknown));
        assert_eq!(out.errors.at(ms), Some(&Members::Unknown));
    }
    spec.sources.insert(("service-2", "pod-b"), a);
    let wrong = read(&history, &pool, &spec, 8, 42, MAX).unwrap();
    assert_eq!(
        wrong.intervals[1].observation,
        Observation::Gap(Gap::MixedSeries)
    );
    spec.sources.insert(("service-2", "pod-b"), b);
    let out = read(&history, &pool, &spec, 8, 42, MAX).unwrap();
    assert_eq!(
        out.intervals[0].observation,
        Observation::Sampled(SampledChange {
            first_ms: 10,
            last_ms: 15,
            request_delta: 20,
            error_delta: 2,
            requests_per_second: 4000.0,
            error_ratio: 0.1,
        })
    );
    assert_eq!(
        out.intervals[1].observation,
        Observation::Sampled(SampledChange {
            first_ms: 30,
            last_ms: 35,
            request_delta: 5,
            error_delta: 0,
            requests_per_second: 1000.0,
            error_ratio: 0.0,
        })
    );
    // One point on each side is never an interval.
    let clipped = read(&history, &pool, &spec, 15, 35, MAX).unwrap();
    assert_eq!(clipped.intervals.len(), 2);
    assert!(clipped
        .intervals
        .iter()
        .all(|r| r.observation == Observation::Gap(Gap::InsufficientSamples)));
}

#[test]
fn empty_set_watch_hole_and_unsampled_member_stay_distinct() {
    let mut frames: Vec<Value> = serde_json::from_slice(SERVICES).unwrap();
    let mut active = frames.remove(0);
    let mut empty = active.clone();
    empty["until_ms"] = json!(13);
    empty["endpoint_slices"][0]["metadata"]["resourceVersion"] = json!("empty");
    empty["endpoint_slices"][0]["endpoints"] = json!([]);
    active["from_ms"] = json!(16);
    let history =
        ServiceMetrics::import(OWNER, &serde_json::to_vec(&[empty, active]).unwrap(), PODS)
            .unwrap();
    let (_root, mut pool) = setup();
    let (defs, a) = pair(&mut pool, &[], &[]);
    write(
        &mut pool,
        defs,
        &samples(a, &[(10, 10.0, 1.0), (14, 14.0, 2.0)]),
        true,
    );
    let spec = link(a);
    let out = read(&history, &pool, &spec, 10, 20, MAX).unwrap();
    assert_eq!(out.intervals.len(), 1);
    assert_eq!(out.intervals[0].from_ms, 16);
    assert_eq!(
        out.intervals[0].observation,
        Observation::Gap(Gap::MissingOrStale)
    );
    for report in [&out.requests, &out.errors] {
        assert!(
            matches!(report.at(12), Some(Members::Known { backends, .. }) if backends.is_empty())
        );
        assert_eq!(report.at(13), Some(&Members::Unknown));
        assert!(matches!(report.at(16), Some(Members::Known {backends, ..})
            if backends.len() == 1 && backends[0].evidence == Evidence::Missing));
    }
}

#[test]
fn zero_resets_invalid_counts_and_impossible_subsets_preserve_all_raw_points() {
    let history = ServiceMetrics::import(OWNER, SERVICES, PODS).unwrap();
    let (_root, mut pool) = setup();
    let (mut defs, a) = pair(&mut pool, &[], &[]);
    let spec = link(a);
    // A later recovery must not mask an interior reset or an impossible
    // per-scrape error increment, even when both endpoints look plausible.
    for (middle_total, middle_failed, end_total, end_failed, reason) in [
        (10.0, 2.0, 10.0, 2.0, Gap::ZeroRequests),
        (8.0, 2.0, 20.0, 4.0, Gap::Reset),
        (12.0, 1.0, 20.0, 4.0, Gap::Reset),
        (11.0, 4.0, 20.0, 4.0, Gap::ExcessErrors),
        (11.0, 12.0, 20.0, 13.0, Gap::ExcessErrors),
        (12.0, 2.0, 12.0, 3.0, Gap::ExcessErrors),
        (-1.0, 0.0, 20.0, 4.0, Gap::InvalidCount),
        (12.0, 2.5, 20.0, 4.0, Gap::InvalidCount),
        (12.0, 2.0, 9_007_199_254_740_992.0, 4.0, Gap::InvalidCount),
    ] {
        let rows = samples(
            a,
            &[
                (10, 10.0, 2.0),
                (12, middle_total, middle_failed),
                (14, end_total, end_failed),
            ],
        );
        write(&mut pool, std::mem::take(&mut defs), &rows, true);
        let out = read(&history, &pool, &spec, 10, 15, MAX).unwrap();
        assert_eq!(out.intervals[0].observation, Observation::Gap(reason));
        for (id, ms, value) in rows {
            let report = if id == a.requests {
                &out.requests
            } else {
                &out.errors
            };
            let points = raw(report, ms, "pod-a");
            assert_eq!(points.len(), 1);
            assert_eq!(
                (points[0].series_id, points[0].timestamp_ms, points[0].value),
                (id, ms, value)
            );
        }
        assert!(!serde_json::to_string(&out).unwrap().contains("error_ratio"));
    }
}

#[test]
fn missing_skewed_and_stale_scrapes_cannot_be_filled_from_other_timestamps() {
    let history = ServiceMetrics::import(OWNER, SERVICES, PODS).unwrap();
    let (_root, mut pool) = setup();
    let (defs, a) = pair(&mut pool, &[], &[]);
    let spec = link(a);
    let query = |pool: &Pool| read(&history, pool, &spec, 10, 15, MAX).unwrap();
    write(
        &mut pool,
        defs,
        &[(a.requests, 10, 10.0), (a.requests, 14, 14.0)],
        true,
    );
    assert_eq!(
        query(&pool).intervals[0].observation,
        Observation::Gap(Gap::MissingOrStale)
    );
    write(
        &mut pool,
        vec![],
        &[(a.errors, 10, 2.0), (a.errors, 14, 3.0)],
        true,
    );
    assert_eq!(
        query(&pool).intervals[0].observation,
        Observation::Gap(Gap::MissingScrape)
    );
    write(
        &mut pool,
        vec![],
        &[(a.requests, 12, 12.0), (a.errors, 11, 2.0)],
        true,
    );
    let skewed = query(&pool);
    assert_eq!(
        skewed.intervals[0].observation,
        Observation::Gap(Gap::Unaligned)
    );
    assert!(raw(&skewed.errors, 12, "pod-a").is_empty());
    assert_eq!(raw(&skewed.errors, 11, "pod-a")[0].value, 2.0);

    // The regular scalar reports now have exactly matching finite samples.
    // The stale LWW winner at 11 is between scheduled observations.
    let stale = f64::from_bits(hourwing_promql::STALE_NAN);
    let seq = write(
        &mut pool,
        vec![],
        &[(a.errors, 11, stale), (a.errors, 12, 2.0)],
        true,
    );
    let out = query(&pool);
    assert!(raw(&out.errors, 11, "pod-a").is_empty());
    assert_eq!(
        out.intervals[0].observation,
        Observation::Gap(Gap::Stale {
            series_id: a.errors,
            timestamp_ms: 11,
            origin: OriginSeq::new(Epoch::FIRST, seq, 0)
        })
    );
    for ms in [10, 12, 14] {
        assert_eq!(raw(&out.requests, ms, "pod-a").len(), 1);
        assert_eq!(raw(&out.errors, ms, "pod-a").len(), 1);
    }
    assert_eq!(
        read(
            &history,
            &pool,
            &spec,
            10,
            15,
            Budget {
                max_points: 12,
                ..MAX
            }
        ),
        Err(Error::Budget)
    );
    assert_eq!(
        read(&history, &pool, &spec, 12, 15, MAX).unwrap().intervals[0].observation,
        Observation::Sampled(SampledChange {
            first_ms: 12,
            last_ms: 14,
            request_delta: 2,
            error_delta: 1,
            requests_per_second: 1000.0,
            error_ratio: 0.5
        })
    );
    assert_eq!(
        read(&history, &pool, &spec, 12, 17, MAX).unwrap().intervals[0].observation,
        Observation::Gap(Gap::MissingScrape)
    );
    write(&mut pool, vec![], &[(a.requests, 12, stale)], true);
    assert_eq!(
        read(&history, &pool, &spec, 12, 13, MAX).unwrap().intervals[0].observation,
        Observation::Gap(Gap::MissingOrStale)
    );
}

#[test]
fn exact_series_uid_run_and_every_non_name_label_must_agree() {
    let history = ServiceMetrics::import(OWNER, SERVICES, PODS).unwrap();
    let changes = [(10, 100.0, 10.0), (12, 110.0, 11.0)];
    for (shared, errors) in [
        (vec![("pod_uid", "")], vec![]),
        (vec![("service_uid", "")], vec![]),
        (vec![("counter_run", "")], vec![]),
        (vec![("counter_run", "other-run")], vec![]),
        (vec![], vec![("collector", "sidecar")]),
        (vec![], vec![("private", "different")]),
        (vec![], vec![("counter_run", "other-run")]),
        (vec![], vec![("private", "")]),
    ] {
        let (_root, mut pool) = setup();
        let (defs, a) = pair(&mut pool, &shared, &errors);
        write(&mut pool, defs, &samples(a, &changes), true);
        let out = read(&history, &pool, &link(a), 10, 13, MAX).unwrap();
        assert_eq!(
            out.intervals[0].observation,
            Observation::Gap(Gap::SourceMismatch),
            "{shared:?} {errors:?}"
        );
        assert_eq!(raw(&out.requests, 10, "pod-a")[0].series_id, a.requests);
        assert_eq!(raw(&out.errors, 12, "pod-a")[0].series_id, a.errors);
    }

    let (_root, mut pool) = setup();
    let (defs, a) = pair(&mut pool, &[], &[]);
    write(&mut pool, defs, &samples(a, &changes), true);
    let wrong = Source {
        incarnation: ("pod_uid", "pod-a"),
        ..a
    };
    assert_eq!(
        read(&history, &pool, &link(wrong), 10, 13, MAX)
            .unwrap()
            .intervals[0]
            .observation,
        Observation::Gap(Gap::SourceMismatch)
    );
    let replica = define(&mut pool, REQUESTS, &[("replica", "second")]);
    let id = replica.series_id;
    write(&mut pool, vec![replica], &[(id, 10, 999.0)], true);
    let out = read(&history, &pool, &link(a), 10, 13, MAX).unwrap();
    assert_eq!(
        out.intervals[0].observation,
        Observation::Gap(Gap::MixedSeries)
    );
    assert_eq!(raw(&out.requests, 10, "pod-a").len(), 2);
    assert_eq!(raw(&out.errors, 10, "pod-a").len(), 1);
}

#[test]
fn both_exact_grants_must_cover_all_generations_before_storage_access() {
    let history = recreated();
    let (_root, mut pool) = setup();
    let (defs, a) = pair(&mut pool, &[], &[]);
    let spec = link(a);
    write(
        &mut pool,
        defs,
        &samples(a, &[(10, 100.0, 10.0), (12, 110.0, 11.0)]),
        true,
    );
    let mut total = grant(REQUESTS);
    let mut failed = grant(ERRORS);
    // If the first read reaches this nonexistent tablet it returns Unavailable.
    total.tablet = TabletId(99);
    failed.tablet = total.tablet;
    failed.generations.remove("service-2");
    let absent = CounterLink {
        tablet: total.tablet,
        ..link(a)
    };
    let denial = |r: &Grant<'_>, e: &Grant<'_>| {
        history
            .read_counters(&absent, [r, e], &pool, 8, 42, MAX)
            .unwrap_err()
    };
    assert_eq!(denial(&total, &failed), Error::Forbidden);
    failed
        .generations
        .insert("service-2", BTreeSet::from(["pod-a"]));
    assert_eq!(denial(&total, &failed), Error::Forbidden);
    failed
        .generations
        .insert("service-2", BTreeSet::from(["pod-b"]));
    assert_eq!(denial(&total, &failed), Error::Unavailable);
    total.tablet = TABLET;
    failed.tablet = TABLET;
    for foreign in [
        absent,
        CounterLink {
            owner: EntityScope {
                scope: ScopeId(3),
                ..OWNER
            },
            ..link(a)
        },
    ] {
        assert_eq!(
            read(&history, &pool, &foreign, 10, 13, MAX),
            Err(Error::Forbidden)
        );
    }
    let denial = |r: &Grant<'_>, e: &Grant<'_>| {
        history
            .read_counters(&spec, [r, e], &pool, 8, 42, MAX)
            .unwrap_err()
    };
    for other in [
        Grant {
            metric: "another_total",
            ..grant(ERRORS)
        },
        Grant {
            metric: REQUESTS,
            ..grant(ERRORS)
        },
        Grant {
            tablet: TabletId(2),
            ..grant(ERRORS)
        },
        Grant {
            owner: EntityScope {
                scope: ScopeId(3),
                ..OWNER
            },
            ..grant(ERRORS)
        },
        Grant {
            owner: EntityScope {
                cluster: Some("west"),
                ..OWNER
            },
            ..grant(ERRORS)
        },
        Grant {
            owner: EntityScope {
                namespace: "dev",
                ..OWNER
            },
            ..grant(ERRORS)
        },
        Grant {
            window: TimeRange::half_open(8, 41).unwrap(),
            ..grant(ERRORS)
        },
        Grant {
            tcp_vip: "10.96.0.41:80".parse().unwrap(),
            ..grant(ERRORS)
        },
        Grant {
            service: "other",
            ..grant(ERRORS)
        },
    ] {
        assert_eq!(denial(&total, &other), Error::Forbidden);
    }
    assert_eq!(denial(&failed, &total), Error::Forbidden);
    total.generations.remove("service-2");
    assert_eq!(denial(&total, &failed), Error::Forbidden);
    for invalid in [
        CounterLink {
            requests: ERRORS,
            ..link(a)
        },
        CounterLink {
            errors: ".*",
            ..link(a)
        },
        CounterLink {
            period_ms: 0,
            ..link(a)
        },
        CounterLink {
            phase_ms: 2,
            ..link(a)
        },
    ] {
        assert_eq!(
            read(&history, &pool, &invalid, 10, 13, MAX),
            Err(Error::InvalidInput)
        );
    }
    pool.fence_tablet(TABLET, Epoch(2)).unwrap();
    assert_eq!(
        read(&history, &pool, &spec, 10, 13, MAX),
        Err(Error::Unavailable)
    );
}

#[test]
fn a_contradictory_service_uid_fails_closed_even_on_the_second_metric() {
    let history = ServiceMetrics::import(OWNER, SERVICES, PODS).unwrap();
    let (_root, mut pool) = setup();
    let (defs, a) = pair(&mut pool, &[], &[("k8s.service.uid", "service-2")]);
    write(
        &mut pool,
        defs,
        &samples(a, &[(10, 100.0, 10.0), (12, 110.0, 11.0)]),
        true,
    );
    assert_eq!(
        read(&history, &pool, &link(a), 10, 13, MAX),
        Err(Error::Forbidden)
    );
}

#[test]
fn compact_output_counts_escaped_borrowed_fields_even_without_points() {
    let history = ServiceMetrics::import(OWNER, SERVICES, PODS).unwrap();
    let (_root, mut pool) = setup();
    let (_, a) = pair(&mut pool, &[], &[]);
    let spec = link(a);
    let small = Budget {
        max_bytes: 64 << 10,
        max_queries: 0,
        max_points: 0,
        ..MAX
    };
    let empty = read(&history, &pool, &spec, 8, 9, small).unwrap();
    assert!(empty.intervals.is_empty());
    let large = "\n".repeat(20_000);
    let requests = Grant {
        service: &large,
        ..grant(REQUESTS)
    };
    let errors = Grant {
        service: &large,
        ..grant(ERRORS)
    };
    assert_eq!(
        history.read_counters(&spec, [&requests, &errors], &pool, 8, 9, small),
        Err(Error::Budget)
    );
}
