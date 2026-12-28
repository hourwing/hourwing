// SPDX-License-Identifier: Apache-2.0
//! Registered classic buckets on the same committed pool and Kubernetes
//! importers used by the scalar Service reader.

#[path = "latency/batch.rs"]
mod batch;
#[path = "latency/compare.rs"]
mod compare;

use super::metrics::latency::{
    Bucket, Gap, LatencyLink, LatencyReport, Observation, Quantile, Value as Sample, MAX_BUCKETS,
};
use super::metrics::watch::{Capture, Limits, Source};
use super::*;

const LATENCY: &str = "http_request_duration_seconds_bucket";
const RUN: &str = "collector-incarnation-17";
const EXACT: Budget = Budget {
    max_endpoints: 1,
    max_queries: 1,
    max_points: 9,
    ..MAX
};
const LE: [&str; 3] = ["0.5", "1", "+Inf"];
const SCRAPES: [(i64, [f64; 3]); 3] = [
    (11, [20., 80., 100.]),
    (14, [60., 130., 150.]),
    (17, [110., 180., 200.]),
];

type Buckets = [Bucket<'static>; 3];
type Row = (SeriesId, i64, f64);

fn history() -> ServiceMetrics<'static> {
    ServiceMetrics::import(OWNER, SERVICES, PODS).unwrap()
}

fn auth() -> Grant<'static> {
    Grant {
        metric: LATENCY,
        ..grant()
    }
}

fn link<'a>(buckets: &'a [Bucket<'a>]) -> LatencyLink<'a> {
    LatencyLink {
        owner: OWNER,
        tablet: TABLET,
        service_uid: "service-1",
        pod_uid: "pod-a",
        metric: LATENCY,
        counter_run: RUN,
        buckets,
        period_ms: 3,
        phase_ms: 2,
    }
}

fn series(pool: &mut Pool, le: &str, overrides: &[(&str, &str)]) -> SeriesDef {
    let mut labels = BTreeMap::from([
        ("__name__", LATENCY),
        ("le", le),
        ("pod_uid", "pod-a"),
        ("service_uid", "service-1"),
        ("counter_run", RUN),
    ]);
    for &(key, value) in overrides {
        if value.is_empty() {
            labels.remove(key);
        } else {
            labels.insert(key, value);
        }
    }
    define(pool, OWNER.scope, &labels.into_iter().collect::<Vec<_>>())
}

fn histogram(pool: &mut Pool, middle: &[(&str, &str)]) -> (Vec<SeriesDef>, Buckets) {
    let defs = vec![
        series(pool, LE[0], &[]),
        series(pool, LE[1], middle),
        series(pool, LE[2], &[]),
    ];
    let buckets = std::array::from_fn(|i| Bucket {
        le: LE[i],
        series_id: defs[i].series_id,
    });
    (defs, buckets)
}

fn rows(buckets: &Buckets, scrapes: &[(i64, [f64; 3])]) -> Vec<Row> {
    let mut rows = Vec::new();
    for &(ms, values) in scrapes {
        for (bucket, value) in buckets.iter().zip(values) {
            rows.push((bucket.series_id, ms, value));
        }
    }
    rows
}

fn populated() -> (tempfile::TempDir, Pool, Buckets) {
    let (root, mut pool) = setup();
    let (defs, buckets) = histogram(&mut pool, &[]);
    write(&mut pool, defs, &rows(&buckets, &SCRAPES), true);
    (root, pool, buckets)
}

fn read<'a>(
    history: &ServiceMetrics<'_>,
    pool: &Pool,
    buckets: &'a [Bucket<'a>],
) -> LatencyReport<'a> {
    history
        .read_latency(&link(buckets), &auth(), pool, 10, 20, MAX)
        .unwrap()
}

fn assert_gap(report: &LatencyReport<'_>, reason: Gap) {
    assert_eq!(report.observation, Observation::Gap { reason });
    assert!(report.buckets.iter().all(|b| b.delta.is_none()));
    assert!(!serde_json::to_string(report)
        .unwrap()
        .contains("p99_seconds"));
}

#[test]
fn one_pin_preserves_the_real_span_counts_and_committed_winners_through_reopen() {
    let source = history();
    let (root, mut pool) = setup();
    let (defs, buckets) = histogram(&mut pool, &[]);
    let mut points = rows(&buckets, &SCRAPES);
    points.extend(rows(&buckets, &[(9, [1.; 3]), (20, [0.; 3])]));
    write(&mut pool, defs, &points, true);
    let stale = f64::from_bits(hourwing_promql::STALE_NAN);
    write(
        &mut pool,
        vec![],
        &[(buckets[1].series_id, 14, stale)],
        false,
    );

    let query = |pool: &Pool| {
        source
            .read_latency(&link(&buckets), &auth(), pool, 10, 20, EXACT)
            .unwrap()
    };
    let report = query(&pool);
    let watermark = ReadWatermark::new(Epoch::FIRST, TabletSeq::FIRST);
    assert_eq!(report.watermark, Some(watermark));
    assert_eq!((report.service_uid, report.pod_uid), ("service-1", "pod-a"));
    assert_eq!((report.from_ms, report.until_ms), (10, 20));
    assert_eq!(
        report.observation,
        Observation::Interval {
            first_ms: 11,
            last_ms: 17,
            count: 100,
            quantile: Quantile::Estimated { p99_seconds: 0.95 },
        }
    );
    for (i, bucket) in report.buckets.iter().enumerate() {
        assert_eq!(bucket.bucket, buckets[i]);
        assert_eq!(bucket.delta, Some([90, 100, 100][i]));
        assert_eq!(bucket.samples.len(), 3);
        for (row, (ms, counts)) in bucket.samples.iter().zip(SCRAPES) {
            assert_eq!(row.timestamp_ms, ms);
            assert_eq!(row.start_timestamp_ms, 0);
            assert_eq!(row.value, Sample::Float(counts[i]));
            assert!(row.origin.is_visible_at(watermark));
        }
    }
    let encoded = serde_json::to_string(&report).unwrap();
    assert!(encoded.contains("+Inf"));
    assert!(!encoded.contains("do-not-export") && !encoded.contains(RUN));
    pool.advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq(2))
        .unwrap();
    let invalid = query(&pool);
    assert_gap(&invalid, Gap::Stale);
    let winner = &invalid.buckets[1].samples[1];
    assert_eq!(winner.value, Sample::Stale);
    assert_eq!(winner.origin.tablet_seq, 2);
    assert_eq!(invalid.watermark.unwrap().committed_seq, TabletSeq(2));
    // A later valid correction replaces just one sample in the interval.
    write(&mut pool, vec![], &[(buckets[1].series_id, 14, 130.)], true);
    let corrected = query(&pool);
    assert_eq!(corrected.observation, report.observation);
    assert_eq!(corrected.buckets[1].samples[1].origin.tablet_seq, 3);
    assert!(!pool.sim_step_checkpoint_l0().unwrap().is_empty());
    drop(pool);
    assert_eq!(query(&open(root.path())), corrected);
}

#[test]
fn preserve_deltas_for_empty_traffic_infinite_tail_and_precision_loss() {
    let source = history();
    let (_root, mut pool, buckets) = populated();
    for (last, quantile) in [
        ([0., 0., 0.], Quantile::ZeroObservations),
        ([10., 98., 100.], Quantile::UnboundedTail),
        ([0., 99., 100.], Quantile::Estimated { p99_seconds: 1.0 }),
        ([0., 1e12, 1e12 + 1.], Quantile::InsufficientPrecision),
    ] {
        let points = rows(&buckets, &[(11, [0.; 3]), (14, [0.; 3]), (17, last)]);
        write(&mut pool, vec![], &points, true);
        let report = read(&source, &pool, &buckets);
        assert_eq!(
            report.observation,
            Observation::Interval {
                first_ms: 11,
                last_ms: 17,
                count: last[2] as u64,
                quantile,
            }
        );
        for (evidence, value) in report.buckets.iter().zip(last) {
            assert_eq!(evidence.delta, Some(value as u64));
        }
    }
}

#[test]
fn every_intermediate_count_and_step_must_be_cumulative_before_interpolation() {
    let source = history();
    let (_root, mut pool, buckets) = populated();
    for (value, reason) in [
        (19., Gap::Reset),
        (131., Gap::NonCumulative),
        // The raw middle scrape and both endpoints look cumulative,
        // but the first bucket gained 51 while the next gained only 50.
        (71., Gap::NonCumulativeDelta),
        (60.25, Gap::InvalidCount),
        (-1., Gap::InvalidCount),
        (9_007_199_254_740_992., Gap::InvalidCount),
        (f64::INFINITY, Gap::InvalidCount),
        (f64::NAN, Gap::InvalidCount),
        (f64::from_bits(hourwing_promql::STALE_NAN), Gap::Stale),
    ] {
        write(
            &mut pool,
            vec![],
            &[(buckets[0].series_id, 14, value)],
            true,
        );
        let report = read(&source, &pool, &buckets);
        assert_gap(&report, reason);
        assert_eq!(report.buckets[0].samples.len(), 3);
    }
}

#[test]
fn stale_between_complete_scrapes_is_charged_and_retained() {
    let source = history();
    let (_root, mut pool, buckets) = populated();
    let stale = f64::from_bits(hourwing_promql::STALE_NAN);
    write(
        &mut pool,
        vec![],
        &[(buckets[2].series_id, 15, stale)],
        true,
    );
    assert_eq!(
        source.read_latency(&link(&buckets), &auth(), &pool, 10, 20, EXACT),
        Err(Error::Budget)
    );
    let report = read(&source, &pool, &buckets);
    assert_gap(&report, Gap::Stale);
    let row = &report.buckets[2].samples[2];
    assert_eq!(row.value, Sample::Stale);
    assert_eq!(row.timestamp_ms, 15);
}

#[test]
fn no_missing_or_skewed_scrape_even_at_either_edge_or_across_all_buckets() {
    let source = history();
    for (remove, shift, reason) in [
        (vec![1, 4, 7], None, Gap::MissingBucket),
        (vec![2, 5, 8], None, Gap::MissingBucket),
        (vec![4], None, Gap::MissingScrape),
        (vec![0, 1, 2], None, Gap::MissingScrape),
        (vec![3, 4, 5], None, Gap::MissingScrape),
        (vec![6, 7, 8], None, Gap::MissingScrape),
        (vec![], Some(4usize), Gap::Unaligned),
        (vec![], Some(3), Gap::Unaligned),
    ] {
        let (_root, mut pool) = setup();
        let (defs, buckets) = histogram(&mut pool, &[]);
        let mut points = rows(&buckets, &SCRAPES);
        if let Some(index) = shift {
            points[index].1 += 1;
        }
        for i in remove.into_iter().rev() {
            points.remove(i);
        }
        write(&mut pool, defs, &points, true);
        let report = read(&source, &pool, &buckets);
        assert_gap(&report, reason);
        assert_eq!(
            report
                .buckets
                .iter()
                .map(|b| b.samples.len())
                .sum::<usize>(),
            points.len()
        );
    }
    let (_root, pool, buckets) = populated();
    let single = source
        .read_latency(&link(&buckets), &auth(), &pool, 13, 16, MAX)
        .unwrap();
    assert_gap(&single, Gap::InsufficientSamples);
}

fn replace_with_starts(pool: &mut Pool, buckets: &Buckets, starts: [i64; 9]) {
    let seq = pool.tablet_fence_state(TABLET).unwrap().durable_seq.0 + 1;
    let batch = NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TABLET,
            epoch: Epoch::FIRST,
            scope_id: OWNER.scope,
            sub_batch_id: SubBatchId(seq.into()),
            payload_sha256: [seq as u8; 32],
            series_defs: vec![],
            samples: rows(buckets, &SCRAPES)
                .into_iter()
                .map(|(id, ms, v)| (id, ms, SampleValue::Float(v)))
                .collect(),
            exemplars: vec![],
        }],
    };
    let mut result = pool.submit_node_write_batch_with_starts(batch, &[starts.to_vec()]);
    let committed = result.results.pop().unwrap().unwrap().receipt.tablet_seq;
    pool.advance_committed_seq(TABLET, Epoch::FIRST, committed)
        .unwrap();
}

#[test]
fn start_must_be_shared_by_all_buckets_and_all_scrapes_or_uniformly_unset() {
    let source = history();
    let (_root, mut pool, buckets) = populated();
    let expected = read(&source, &pool, &buckets).observation;
    for start in [-1, 0, 11] {
        replace_with_starts(&mut pool, &buckets, [start; 9]);
        let report = read(&source, &pool, &buckets);
        assert_eq!(report.observation, expected);
        assert!(report
            .buckets
            .iter()
            .all(|b| b.samples.iter().all(|s| s.start_timestamp_ms == start)));
    }
    for (starts, reason) in [
        ([7, 7, 7, 7, 0, 7, 7, 7, 7], Gap::StartMismatch),
        ([7, 7, 8, 7, 7, 8, 7, 7, 8], Gap::StartMismatch),
        ([7, 7, 7, 9, 9, 9, 7, 7, 7], Gap::StartMismatch),
        ([7, 7, 7, 7, 15, 7, 7, 7, 7], Gap::InvalidStart),
    ] {
        replace_with_starts(&mut pool, &buckets, starts);
        assert_gap(&read(&source, &pool, &buckets), reason);
    }
}

#[test]
fn exact_registration_never_hides_extra_buckets_replicas_or_a_different_run() {
    let source = history();
    let (_root, pool, buckets) = populated();
    // A host registration missing the interior le is not complete.
    assert_gap(
        &read(&source, &pool, &[buckets[0], buckets[2]]),
        Gap::MixedSeries,
    );
    let mut wrong_spelling = buckets;
    wrong_spelling[0].le = "0.50";
    assert_gap(&read(&source, &pool, &wrong_spelling), Gap::SourceMismatch);

    for (ms, change) in [
        (14, ("replica", "secondary")),
        (13, ("counter_run", "other")),
    ] {
        let (_root, mut pool, buckets) = populated();
        let replica = series(&mut pool, "1", &[change]);
        let id = replica.series_id;
        write(&mut pool, vec![replica], &[(id, ms, 777.)], true);
        assert_eq!(
            source.read_latency(&link(&buckets), &auth(), &pool, 10, 20, EXACT),
            Err(Error::Budget)
        );
        let report = read(&source, &pool, &buckets);
        assert_gap(&report, Gap::MixedSeries);
        assert!(report.buckets.iter().all(|b| b.bucket.series_id != id));
    }
}

#[test]
fn require_explicit_uids_run_boundary_and_identical_private_dimensions() {
    let source = history();
    for change in [
        ("pod_uid", ""),
        ("service_uid", ""),
        ("service", "other"),
        ("counter_run", ""),
        ("counter_run", "another-run"),
        ("le", ""),
        ("le", "1.5"),
        ("private", "different"),
        ("collector", "sidecar"),
    ] {
        let (_root, mut pool) = setup();
        let (defs, buckets) = histogram(&mut pool, &[change]);
        write(&mut pool, defs, &rows(&buckets, &SCRAPES), true);
        assert_gap(&read(&source, &pool, &buckets), Gap::SourceMismatch);
    }
    for change in [("k8s.pod.uid", "pod-b"), ("service_uid", "service-2")] {
        let (_root, mut pool) = setup();
        let (defs, buckets) = histogram(&mut pool, &[change]);
        write(&mut pool, defs, &rows(&buckets, &SCRAPES), true);
        assert_eq!(
            source.read_latency(&link(&buckets), &auth(), &pool, 10, 20, MAX),
            Err(Error::Forbidden)
        );
    }
}

#[test]
fn validate_seconds_schedule_schema_and_grant_before_a_storage_read() {
    let source = history();
    let (_root, pool, buckets) = populated();
    let invalid = |spec: &LatencyLink<'_>| {
        let grant = Grant {
            metric: spec.metric,
            ..auth()
        };
        source
            .read_latency(spec, &grant, &pool, 10, 20, MAX)
            .unwrap_err()
    };
    for le in ["-1", "0.5", "0.50", "0.1", "NaN", "+Inf", "1e999", "1s"] {
        let mut bad = buckets;
        bad[1].le = le;
        assert_eq!(invalid(&link(&bad)), Error::InvalidInput);
    }
    let mut duplicate = buckets;
    duplicate[1].series_id = duplicate[2].series_id;
    assert_eq!(invalid(&link(&duplicate)), Error::InvalidInput);
    assert_eq!(invalid(&link(&buckets[..2])), Error::InvalidInput);
    assert_eq!(invalid(&link(&buckets[2..])), Error::InvalidInput);
    assert_eq!(
        invalid(&link(&[buckets[0]; MAX_BUCKETS + 1])),
        Error::Budget
    );
    for metric in [
        "latency_milliseconds_bucket",
        "latency_seconds_sum",
        "_seconds_bucket",
    ] {
        assert_eq!(
            invalid(&LatencyLink {
                metric,
                ..link(&buckets)
            }),
            Error::InvalidInput
        );
    }
    for (period_ms, phase_ms) in [(0, 0), (3, -1), (3, 3), (86_400_001, 0)] {
        assert_eq!(
            invalid(&LatencyLink {
                period_ms,
                phase_ms,
                ..link(&buckets)
            }),
            Error::InvalidInput
        );
    }
    assert_eq!(
        invalid(&LatencyLink {
            counter_run: " ",
            ..link(&buckets)
        }),
        Error::InvalidInput
    );
    for bad in [
        LatencyLink {
            service_uid: "service-2",
            ..link(&buckets)
        },
        LatencyLink {
            pod_uid: "pod-c",
            ..link(&buckets)
        },
        LatencyLink {
            tablet: TabletId(99),
            ..link(&buckets)
        },
        LatencyLink {
            owner: EntityScope {
                scope: ScopeId(3),
                ..OWNER
            },
            ..link(&buckets)
        },
    ] {
        assert_eq!(invalid(&bad), Error::Forbidden);
    }
    assert_eq!(
        source.read_latency(&link(&buckets), &grant(), &pool, 10, 20, MAX),
        Err(Error::Forbidden)
    );
}

#[test]
fn whole_read_limits_and_a_fenced_tablet_never_yield_a_prefix() {
    let source = history();
    let (_root, mut pool, buckets) = populated();
    for low in [
        Budget {
            max_points: 8,
            ..MAX
        },
        Budget {
            max_queries: 0,
            ..MAX
        },
        Budget {
            max_endpoints: 0,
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
        assert_eq!(
            source.read_latency(&link(&buckets), &auth(), &pool, 10, 20, low),
            Err(Error::Budget)
        );
    }
    // No pin in [8,9), but the complete encoded report must still fit.
    let small = Budget {
        max_queries: 0,
        max_points: 0,
        max_bytes: 64 << 10,
        ..MAX
    };
    let empty = source
        .read_latency(&link(&buckets), &auth(), &pool, 8, 9, small)
        .unwrap();
    assert_gap(&empty, Gap::UnprovenMembership);
    let escaped = "\n".repeat(34_000);
    let large = Grant {
        service: &escaped,
        ..auth()
    };
    assert_eq!(
        source.read_latency(&link(&buckets), &large, &pool, 8, 9, small),
        Err(Error::Budget)
    );
    pool.fence_tablet(TABLET, Epoch(2)).unwrap();
    assert_eq!(
        source.read_latency(&link(&buckets), &auth(), &pool, 10, 20, MAX),
        Err(Error::Unavailable)
    );
}

#[test]
fn same_name_vip_and_address_cannot_join_generations_or_include_a_peer() {
    let (_root, mut pool, buckets) = populated();
    let source = recreated();
    write(
        &mut pool,
        vec![],
        &rows(&buckets, &[(31, [150., 240., 270.])]),
        true,
    );
    let spec = link(&buckets);
    assert_eq!(
        source.read_latency(&spec, &auth(), &pool, 10, 40, MAX),
        Err(Error::Forbidden)
    );
    let mut permitted = auth();
    permitted
        .generations
        .insert("service-2", BTreeSet::from(["pod-b"]));
    for (start, end) in [(10, 40), (30, 40), (19, 21)] {
        let report = source
            .read_latency(&spec, &permitted, &pool, start, end, MAX)
            .unwrap();
        assert_gap(&report, Gap::UnprovenMembership);
        assert_eq!(report.watermark, None);
    }
    let rolling = rolling();
    assert_eq!(
        rolling.read_latency(&spec, &permitted, &pool, 13, 16, MAX),
        Err(Error::Forbidden)
    );
    permitted
        .generations
        .get_mut("service-1")
        .unwrap()
        .insert("pod-c");
    // Both members are authorized, only pod-a is bound to this link.
    // Read two scrapes within [13,16), ignoring even an invalid peer sample.
    let peer = series(
        &mut pool,
        "1",
        &[
            ("pod_uid", "pod-c"),
            ("pod", "peer"),
            ("instance", "192.0.2.9:8080"),
        ],
    );
    let peer_id = peer.series_id;
    let mut points = rows(&buckets, &[(15, [150., 230., 250.])]);
    points.push((peer_id, 15, -1.));
    write(&mut pool, vec![peer], &points, true);
    let two = LatencyLink {
        period_ms: 1,
        phase_ms: 0,
        ..spec
    };
    let report = rolling
        .read_latency(&two, &permitted, &pool, 14, 16, MAX)
        .unwrap();
    assert_eq!(
        report.observation,
        Observation::Interval {
            first_ms: 14,
            last_ms: 15,
            count: 100,
            quantile: Quantile::Estimated { p99_seconds: 0.95 },
        }
    );
}

fn capture(bytes: &[u8]) -> Capture<'static, '_> {
    Capture {
        source: Source {
            owner: OWNER,
            issuer: "local",
        },
        sample_clock: "tablet-clock",
        bytes,
    }
}

// Re-LIST the same objects after [12,14), entirely between scheduled
// scrapes. A read that checked only membership at sample times would pass.
fn watch_bytes(service: bool, split: bool) -> Vec<u8> {
    let input: &[u8] = if service {
        include_bytes!("../../examples/kube_service_watch/capture.json")
    } else {
        include_bytes!("../../examples/kube_entity_watch/capture.json")
    };
    let mut first = serde_json::from_slice::<Vec<Value>>(input)
        .unwrap()
        .remove(0);
    if service {
        first["services"]["list"]["items"][0]["metadata"]["uid"] = json!("service-1");
        first["endpoint_slices"]["list"]["items"][0]["metadata"]["ownerReferences"][0]["uid"] =
            json!("service-1");
    }
    let watch = |ms: i64| {
        let cut = json!({"continuous":true, "through_ms":ms, "observed_ms":ms, "events":[]});
        if service {
            json!([{"services":cut, "endpoint_slices":cut}])
        } else {
            json!([cut])
        }
    };
    first["watch"] = watch(20);
    let mut segments = vec![first];
    if split {
        let mut again = segments[0].clone();
        segments[0]["watch"] = watch(12);
        again["requested_ms"] = json!(13);
        again["observed_ms"] = json!(14);
        segments.push(again);
    }
    serde_json::to_vec(&segments).unwrap()
}

#[test]
fn an_unsampled_watch_hole_on_either_side_stops_the_entire_interval() {
    let (_root, pool, buckets) = populated();
    for (service_gap, pod_gap) in [(false, false), (true, false), (false, true)] {
        let services = watch_bytes(true, service_gap);
        let pods = watch_bytes(false, pod_gap);
        let source =
            ServiceMetrics::import_watch(capture(&services), capture(&pods), Limits::MAX).unwrap();
        let full = read(&source, &pool, &buckets);
        if service_gap || pod_gap {
            assert_gap(&full, Gap::UnprovenMembership);
            assert_eq!(full.watermark, None);
        } else {
            assert!(matches!(
                full.observation,
                Observation::Interval { count: 100, .. }
            ));
        }
        let after = source
            .read_latency(&link(&buckets), &auth(), &pool, 14, 20, MAX)
            .unwrap();
        assert!(matches!(
            after.observation,
            Observation::Interval {
                first_ms: 14,
                last_ms: 17,
                count: 50,
                ..
            }
        ));
    }
}
