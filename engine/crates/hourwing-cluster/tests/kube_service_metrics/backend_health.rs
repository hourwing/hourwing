// SPDX-License-Identifier: Apache-2.0

#[path = "backend_health/compare.rs"]
mod compare;

use super::metrics::backend_health::SampleBounds;
use super::metrics::counters::{self, CounterLink, Source};
use super::metrics::latency::{self, Bucket, LatencyLink};
use super::*;

const ERRORS: &str = "http_errors_total";
const LATENCY: &str = "http_request_duration_seconds_bucket";
const A: (&str, &str) = ("service-1", "pod-a");
const B: (&str, &str) = ("service-2", "pod-b");
type Key = (&'static str, &'static str);
type Buckets = [Bucket<'static>; 2];

fn grants() -> [Grant<'static>; 3] {
    [METRIC, ERRORS, LATENCY].map(|metric| {
        let mut auth = Grant { metric, ..grant() };
        auth.generations.insert(B.0, BTreeSet::from([B.1]));
        auth
    })
}

fn install(
    pool: &mut Pool,
    (service, pod): Key,
    pairs: &[i64],
    scrapes: &[i64],
) -> (Source<'static>, Buckets) {
    let mut series = |metric: &str, le: Option<&str>| {
        let mut labels = vec![
            ("__name__", metric),
            ("service_uid", service),
            ("pod_uid", pod),
            ("counter_run", "run-1"),
        ];
        if let Some(bound) = le {
            labels.push(("le", bound));
        }
        define(pool, OWNER.scope, &labels)
    };
    let mut defs = vec![series(METRIC, None), series(ERRORS, None)];
    let source = Source {
        requests: defs[0].series_id,
        errors: defs[1].series_id,
        incarnation: ("counter_run", "run-1"),
    };
    let mut rows = Vec::new();
    for &ms in pairs {
        rows.push((source.requests, ms, 5.0 * ms as f64));
        rows.push((source.errors, ms, (ms / 2) as f64));
    }
    let buckets = ["1", "+Inf"].map(|le| {
        let def = series(LATENCY, Some(le));
        let series_id = def.series_id;
        defs.push(def);
        rows.extend(scrapes.iter().map(|&ms| (series_id, ms, ms as f64)));
        Bucket { le, series_id }
    });
    write(pool, defs, &rows, true);
    (source, buckets)
}

fn counters(a: Source<'static>) -> CounterLink<'static> {
    CounterLink {
        owner: OWNER,
        tablet: TABLET,
        requests: METRIC,
        errors: ERRORS,
        period_ms: 2,
        phase_ms: 0,
        sources: BTreeMap::from([(A, a)]),
    }
}

fn histogram((service_uid, pod_uid): Key, buckets: &Buckets) -> LatencyLink<'_> {
    LatencyLink {
        owner: OWNER,
        tablet: TABLET,
        metric: LATENCY,
        service_uid,
        pod_uid,
        counter_run: "run-1",
        buckets,
        period_ms: 2,
        phase_ms: 0,
    }
}

#[test]
fn independent_scrape_bounds_match_both_readers_and_charge_every_visit() {
    let history = ServiceMetrics::import(OWNER, SERVICES, PODS).unwrap();
    let auth = grants();
    let times = [10, 12, 14];
    for phase in [0, 1] {
        let (_root, mut pool) = setup();
        let (a, buckets) = install(&mut pool, A, &times, &times.map(|ms| ms + phase));
        let pair = counters(a);
        let links = [LatencyLink {
            phase_ms: phase,
            ..histogram(A, &buckets)
        }];
        let stale = f64::from_bits(hourwing_promql::STALE_NAN);
        write(&mut pool, vec![], &[(a.errors, 11, stale)], false);
        let read = |pool: &Pool, budget| {
            history.read_backend_health(&pair, &links, auth.each_ref(), pool, [10, 16], budget)
        };
        // Two scalar pins, one replay and one histogram pin.
        let exact = Budget {
            max_endpoints: 1,
            max_queries: 4,
            max_points: 6 + 6 + 6,
            ..MAX
        };
        let out = read(&pool, exact).unwrap();
        let plain = history
            .read_counters(&pair, [&auth[0], &auth[1]], &pool, 10, 16, MAX)
            .unwrap();
        assert_eq!(out.requests, plain.requests);
        assert_eq!(out.errors, plain.errors);
        assert_eq!(out.intervals.len(), 1);
        let row = &out.intervals[0];
        assert_eq!(row.counters, plain.intervals[0]);
        let counters::Observation::Sampled(change) = &row.counters.observation else {
            panic!("expected paired counters");
        };
        assert_eq!((change.first_ms, change.last_ms), (10, 14));
        assert_eq!((change.request_delta, change.error_delta), (20, 2));
        assert_eq!(change.error_ratio, 0.1);
        let latency = row.latency.as_ref().unwrap();
        assert_eq!(
            *latency,
            history
                .read_latency(&links[0], &auth[2], &pool, 10, 16, MAX)
                .unwrap()
        );
        assert_eq!(latency.watermark, Some(out.requests.watermark));
        assert_eq!(
            latency.observation,
            latency::Observation::Interval {
                first_ms: 10 + phase,
                last_ms: 14 + phase,
                count: 4,
                quantile: latency::Quantile::Estimated { p99_seconds: 0.99 },
            }
        );
        if phase == 1 {
            assert_eq!(row.sample_bounds, SampleBounds::Different);
            continue;
        }
        assert_eq!(row.sample_bounds, SampleBounds::Same);
        for low in [
            Budget {
                max_queries: 3,
                ..exact
            },
            Budget {
                max_points: 17,
                ..exact
            },
            Budget {
                timeout: Duration::ZERO,
                ..exact
            },
        ] {
            assert_eq!(read(&pool, low), Err(Error::Budget));
        }
        pool.advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq(2))
            .unwrap();
        let mut budget = Budget {
            max_points: 19,
            ..exact
        };
        assert_eq!(read(&pool, budget), Err(Error::Budget));
        budget.max_points += 1; // the extra stale row costs both scan and replay
        let after = read(&pool, budget).unwrap();
        assert!(matches!(
            after.intervals[0].counters.observation,
            counters::Observation::Gap(counters::Gap::Stale {
                timestamp_ms: 11,
                ..
            })
        ));
        let retained = after.intervals[0].latency.as_ref().unwrap();
        assert_eq!(retained.observation, latency.observation);
        assert_eq!(retained.watermark, Some(after.errors.watermark));
    }
}

#[test]
fn gaps_do_not_cross_reused_names_addresses_or_service_generations() {
    let history = recreated();
    let (_root, mut pool) = setup();
    let (a, first) = install(&mut pool, A, &[10, 12, 14, 16, 18], &[10, 18]);
    let (b, last) = install(&mut pool, B, &[], &[30, 32, 34]);
    write(&mut pool, vec![], &[(b.requests, 30, 1.0)], true);
    let mut pair = counters(a);
    pair.sources.insert(B, b);
    let links = [histogram(B, &last), histogram(A, &first)];
    let auth = grants();
    let read = |budget| {
        history.read_backend_health(&pair, &links, auth.each_ref(), &pool, [10, 36], budget)
    };
    let mut budget = Budget {
        max_queries: 7, // no counter replay for B
        max_points: 20 + 4 + 1 + 6,
        ..MAX
    };
    let out = read(budget).unwrap();
    assert_eq!(out.requests.at(25), Some(&Members::Unknown));
    assert_eq!(
        known(&out.requests, 30, B.0)[0].at(30)[0].series_id,
        b.requests
    );
    assert_eq!(known(&out.errors, 30, B.0)[0].evidence, Evidence::Missing);
    assert_eq!(out.intervals.len(), 2);
    let plain = history
        .read_counters(&pair, [&auth[0], &auth[1]], &pool, 10, 36, MAX)
        .unwrap();
    for (i, (from, until)) in [(10, 20), (30, 36)].into_iter().enumerate() {
        let row = &out.intervals[i];
        assert_eq!(row.counters, plain.intervals[i]);
        assert_eq!(row.sample_bounds, SampleBounds::Incomplete);
        let single = history
            .read_latency(&links[1 - i], &auth[2], &pool, from, until, MAX)
            .unwrap();
        assert_eq!(row.latency.as_ref(), Some(&single));
    }
    assert!(matches!(
        out.intervals[0].counters.observation,
        counters::Observation::Sampled(_)
    ));
    assert_eq!(
        out.intervals[0].latency.as_ref().unwrap().observation,
        latency::Observation::Gap {
            reason: latency::Gap::MissingScrape
        }
    );
    assert_eq!(
        out.intervals[1].counters.observation,
        counters::Observation::Gap(counters::Gap::MissingOrStale)
    );
    assert!(matches!(
        out.intervals[1].latency.as_ref().unwrap().observation,
        latency::Observation::Interval { count: 4, .. }
    ));
    budget.max_points -= 1;
    assert_eq!(read(budget), Err(Error::Budget));

    // Deny the last generation before any access to the fenced tablet.
    pool.fence_tablet(TABLET, Epoch(2)).unwrap();
    let reject = |auth: &[Grant<'_>; 3], window| {
        history
            .read_backend_health(&pair, &links, auth.each_ref(), &pool, window, MAX)
            .unwrap_err()
    };
    assert_eq!(reject(&auth, [10, 36]), Error::Unavailable);
    let mut other = grants();
    other[1].tablet = TabletId(99);
    assert_eq!(reject(&other, [10, 36]), Error::Forbidden);
    for i in 0..3 {
        let mut revoked = grants();
        revoked[i].generations.remove(B.0);
        assert_eq!(reject(&revoked, [10, 36]), Error::Forbidden);
    }
    let mut revoked = grants();
    revoked[2].generations.remove(A.0);
    assert_eq!(reject(&revoked, [30, 36]), Error::Forbidden);
}

#[test]
fn the_same_uid_gets_fresh_baselines_when_the_membership_changes() {
    let history = rolling();
    let (_root, mut pool) = setup();
    let times = [10, 12, 14];
    let (a, buckets) = install(&mut pool, A, &times, &times);
    let mut auth = grants();
    for grant in &mut auth {
        grant.generations.get_mut(A.0).unwrap().insert("pod-c");
    }
    let out = history
        .read_backend_health(
            &counters(a),
            &[histogram(A, &buckets)],
            auth.each_ref(),
            &pool,
            [10, 16],
            MAX,
        )
        .unwrap();
    assert_eq!(out.intervals.len(), 3);
    assert_eq!(out.intervals[0].sample_bounds, SampleBounds::Same);
    let next = &out.intervals[1];
    assert_eq!(
        next.counters.observation,
        counters::Observation::Gap(counters::Gap::InsufficientSamples)
    );
    let report = next.latency.as_ref().unwrap();
    assert_eq!((report.from_ms, report.until_ms), (13, 16));
    assert_eq!(
        report.observation,
        latency::Observation::Gap {
            reason: latency::Gap::InsufficientSamples
        }
    );
    assert_eq!(report.buckets[0].samples.len(), 1);
    assert_eq!(report.buckets[0].samples[0].timestamp_ms, 14);
    assert!(out.intervals[2].latency.is_none());
}

#[test]
fn unproven_membership_still_charges_the_complete_encoded_result() {
    let history = recreated();
    let (_root, mut pool) = setup();
    let (a, buckets) = install(&mut pool, A, &[10], &[10]);
    let pair = counters(a);
    let links = [histogram(A, &buckets)];
    let escaped = "\n".repeat(16_384);
    let auth = grants().map(|g| Grant {
        service: &escaped,
        ..g
    });
    let read = |budget| {
        history.read_backend_health(&pair, &links, auth.each_ref(), &pool, [20, 30], budget)
    };
    let mut budget = Budget {
        max_queries: 0,
        max_points: 0,
        ..MAX
    };
    let result = read(budget).unwrap();
    assert!(result.intervals.is_empty());
    assert_eq!(result.unproven_latency[0].watermark, None);
    budget.max_bytes = serde_json::to_vec(&result).unwrap().len();
    assert_eq!(read(budget).unwrap(), result);
    budget.max_bytes -= 1;
    assert_eq!(read(budget), Err(Error::Budget));
}
