// SPDX-License-Identifier: Apache-2.0

use super::*;

#[test]
fn split_resets_both_baselines_but_shares_the_cut_and_all_visits() {
    let history = ServiceMetrics::import(OWNER, SERVICES, PODS).unwrap();
    let (_root, mut pool) = setup();
    let (a, buckets) = install(&mut pool, A, &[10, 12], &[11, 13]);
    let [low, high] = buckets.map(|b| b.series_id);
    write(
        &mut pool,
        vec![],
        &[
            (a.requests, 14, 0.),
            (a.errors, 14, 0.),
            (a.requests, 16, 20.),
            (a.errors, 16, 4.),
            (a.requests, 18, 99.), // outside both windows
            (low, 15, 1.),
            (high, 15, 1.),
            (low, 17, 6.),
            (high, 17, 6.),
        ],
        true,
    );
    // Neither side may see these durable but uncommitted replacements.
    write(
        &mut pool,
        vec![],
        &[(a.errors, 12, 0.), (high, 17, 0.)],
        false,
    );
    let cut = ReadWatermark::new(Epoch::FIRST, TabletSeq(2));
    let pair = counters(a);
    let links = [LatencyLink {
        phase_ms: 1,
        ..histogram(A, &buckets)
    }];
    let auth = grants();
    let single = |window| {
        history
            .read_backend_health(&pair, &links, auth.each_ref(), &pool, window, MAX)
            .unwrap()
    };
    let whole = single([10, 18]);
    let row = &whole.intervals[0];
    assert_eq!(
        row.counters.observation,
        counters::Observation::Gap(counters::Gap::Reset)
    );
    assert_eq!(
        row.latency.as_ref().unwrap().observation,
        latency::Observation::Gap {
            reason: latency::Gap::Reset
        }
    );
    let read = |budget| {
        history.compare_backend_health(&pair, &links, auth.each_ref(), &pool, [10, 14, 18], budget)
    };
    let exact = Budget {
        max_endpoints: 1,
        max_queries: 8, // per side: two scalar pins, a replay and a histogram
        max_points: 2 * (4 + 4 + 4),
        ..MAX
    };
    let out = read(exact).unwrap();
    for (side, start, requests, errors, count) in
        [(&out.before, 10, 10, 1, 2), (&out.after, 14, 20, 4, 5)]
    {
        assert_eq!(*side, single([start, start + 4]));
        assert_eq!(side.requests.watermark, cut);
        assert_eq!(side.errors.watermark, cut);
        assert_eq!(side.requests.at(start + 4), None);
        let row = &side.intervals[0];
        assert_eq!(row.sample_bounds, SampleBounds::Different);
        let counters::Observation::Sampled(change) = &row.counters.observation else {
            panic!("expected independent counter deltas");
        };
        assert_eq!((change.first_ms, change.last_ms), (start, start + 2));
        assert_eq!(
            (change.request_delta, change.error_delta),
            (requests, errors)
        );
        assert_eq!(change.error_ratio, errors as f64 / requests as f64);
        let latency = row.latency.as_ref().unwrap();
        assert_eq!(latency.watermark, Some(cut));
        assert_eq!(
            latency.observation,
            latency::Observation::Interval {
                first_ms: start + 1,
                last_ms: start + 3,
                count,
                quantile: latency::Quantile::Estimated { p99_seconds: 0.99 },
            }
        );
    }
    for short in [
        Budget {
            max_queries: 7,
            ..exact
        },
        Budget {
            max_points: 23,
            ..exact
        },
        Budget {
            timeout: Duration::ZERO,
            ..exact
        },
    ] {
        assert_eq!(read(short), Err(Error::Budget));
    }
}

#[test]
fn a_missing_bucket_stays_with_its_generation_and_all_grants_cover_the_last_member() {
    let history = recreated();
    let (_root, mut pool) = setup();
    let (a, first) = install(&mut pool, A, &[16, 18], &[16, 18]);
    let (b, last) = install(&mut pool, B, &[30, 32], &[]);
    let id = last[0].series_id;
    write(&mut pool, vec![], &[(id, 30, 1.), (id, 32, 3.)], true);
    let mut pair = counters(a);
    pair.sources.insert(B, b);
    let links = [histogram(A, &first), histogram(B, &last)];
    let auth = grants();
    let out = history
        .compare_backend_health(&pair, &links, auth.each_ref(), &pool, [16, 25, 34], MAX)
        .unwrap();
    for (side, window, member, absent) in
        [(&out.before, [16, 25], A, B), (&out.after, [25, 34], B, A)]
    {
        assert_eq!(
            *side,
            history
                .read_backend_health(&pair, &links, auth.each_ref(), &pool, window, MAX)
                .unwrap()
        );
        assert_eq!(side.intervals.len(), 1);
        let row = &side.intervals[0].counters;
        assert_eq!((row.service_uid, row.pod_uid), member);
        assert!(matches!(row.observation, counters::Observation::Sampled(_)));
        let gap = &side.unproven_latency[0];
        assert_eq!((gap.service_uid, gap.pod_uid), absent);
        assert_eq!(gap.watermark, None);
    }
    assert_eq!(out.before.requests.at(24), Some(&Members::Unknown));
    assert_eq!(out.after.requests.at(25), Some(&Members::Unknown));
    assert_eq!(out.before.intervals[0].sample_bounds, SampleBounds::Same);
    let after = out.after.intervals[0].latency.as_ref().unwrap();
    assert_eq!(after.buckets[0].samples.len(), 2);
    assert!(after.buckets[1].samples.is_empty());
    assert_eq!(
        after.observation,
        latency::Observation::Gap {
            reason: latency::Gap::MissingBucket
        }
    );

    // Leave B unregistered so only the complete membership preflight
    // (including the histogram grant) can reject it before tablet access.
    pool.fence_tablet(TABLET, Epoch(2)).unwrap();
    let reject = |auth: &[Grant<'_>; 3], split| {
        history
            .compare_backend_health(
                &pair,
                &links[..1],
                auth.each_ref(),
                &pool,
                [16, split, 34],
                MAX,
            )
            .unwrap_err()
    };
    assert_eq!(reject(&auth, 25), Error::Unavailable);
    for i in 0..3 {
        let mut revoked = grants();
        revoked[i].generations.remove(B.0);
        assert_eq!(reject(&revoked, 25), Error::Forbidden);
    }
    for split in [15, 16, 34, 35] {
        assert_eq!(reject(&auth, split), Error::InvalidInput);
    }
}

#[test]
fn unproven_windows_share_result_space_and_the_complete_encoded_limit() {
    let history = recreated();
    let (_root, mut pool) = setup();
    let (a, first) = install(&mut pool, A, &[10], &[10]);
    let (b, last) = install(&mut pool, B, &[30], &[30]);
    let mut pair = counters(a);
    pair.sources.insert(B, b);
    let links = [histogram(A, &first), histogram(B, &last)];
    let budget = Budget {
        max_queries: 0,
        max_points: 0,
        ..MAX
    };
    // Between frames, only the unknown timeline and registered empty
    // buckets cost space. The compact encoding and either side fit, but
    // the result-buffer half of this budget cannot hold both sides.
    let auth = grants();
    let compact =
        |b| history.compare_backend_health(&pair, &links, auth.each_ref(), &pool, [22, 24, 27], b);
    let out = compact(budget).unwrap();
    let tight = Budget {
        max_bytes: serde_json::to_vec(&out).unwrap().len(),
        ..budget
    };
    for (window, side) in [([22, 24], out.before), ([24, 27], out.after)] {
        assert_eq!(
            history.read_backend_health(&pair, &links, auth.each_ref(), &pool, window, tight),
            Ok(side)
        );
    }
    assert_eq!(compact(tight), Err(Error::Budget));

    // Escaping makes the complete JSON framing the binding limit instead.
    let escaped = "\n".repeat(16_384);
    let auth = grants().map(|g| Grant {
        service: &escaped,
        ..g
    });
    let read = |budget| {
        history.compare_backend_health(&pair, &links, auth.each_ref(), &pool, [20, 25, 30], budget)
    };
    let out = read(budget).unwrap();
    let mut exact = Budget {
        max_bytes: serde_json::to_vec(&out).unwrap().len(),
        ..budget
    };
    assert_eq!(read(exact).unwrap(), out);
    exact.max_bytes -= 1;
    assert_eq!(read(exact), Err(Error::Budget));
}
