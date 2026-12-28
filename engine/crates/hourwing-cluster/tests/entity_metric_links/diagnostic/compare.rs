// SPDX-License-Identifier: Apache-2.0
//! Adjacent windows on the real committed tablet used by the batch tests.

use super::batch::{named, seed_pair, SIDE};
use super::*;

#[test]
fn one_cut_matches_both_batches_and_counts_the_shared_endpoint_once() {
    let (_root, mut pool) = setup();
    let history = history();
    let links = DiagnosticLinks::for_pods(OWNER, &history, CPU, BINDINGS).unwrap();
    let [app_ids, side_ids] = seed_pair(&mut pool);
    let mut points = Vec::new();
    for (ids, restarts) in [(app_ids, 4.0), (side_ids, 3.0)] {
        let end = [3.75, 72.0, 13.0, 32.0, 128.0, restarts];
        points.extend(ids.into_iter().zip(end).map(|(id, v)| (id, 14, v)));
    }
    write(&mut pool, vec![], &points, true);
    write(
        &mut pool,
        vec![],
        &[(app_ids[5], 12, 4.0), (side_ids[0], 12, 2.5)],
        false,
    );
    let app = named("app");
    let mut side = named(SIDE);
    side.reverse();
    let groups: [&[SourceGrant<'_>]; 2] = [&side, &app];
    let exact = MetricBudget {
        max_series: 12,
        max_samples: 36,
        ..MAX
    };
    let compare = |pool: &Pool, seq| {
        let pairs = links
            .compare_batch(&groups, pool, 10, 12, 14, exact)
            .unwrap();
        assert_eq!(pairs.len(), groups.len());
        let watermark = ReadWatermark::new(Epoch::FIRST, seq);
        for window in [range(10, 13), range(12, 15)] {
            let batch = links.read_batch(&groups, pool, window, exact).unwrap();
            for (pair, expected) in pairs.iter().zip(batch) {
                let actual = if window.min_ts == 10 {
                    &pair.before
                } else {
                    &pair.after
                };
                assert_eq!(actual, &expected);
                assert_eq!(actual.memory(), expected.memory());
                assert_eq!(actual.cpu().watermark, watermark);
                assert_eq!(actual.container().watermark, watermark);
            }
        }
        pairs
    };
    let original = compare(&pool, TabletSeq(3));
    let first = original[0].before.cpu_delta.unwrap();
    let second = original[0].after.cpu_delta.unwrap();
    assert_eq!(first.usage_seconds, Ok(1.25));
    assert_eq!(second.usage_seconds, Ok(2.0));
    assert_eq!(first.throttled_fraction, Ok(0.25));
    assert_eq!(second.throttled_fraction, Ok(0.4));
    assert_eq!(original[1].before.restart_delta, Ok(0));
    assert_eq!(original[1].before.cpu_delta, Ok(first));
    assert_eq!(original[1].after.restart_delta, Ok(1));
    assert_eq!(original[1].after.cpu_delta, Err(Gap::Restarted));
    let [middle, end] = original[1].after.memory().unwrap();
    assert_eq!(middle.timestamp_ms, 12);
    assert_eq!(middle.fraction, Err(ContainerGap::ZeroLimit));
    assert_eq!(end.fraction, Ok(0.25));

    pool.advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq(4))
        .unwrap();
    let updated = compare(&pool, TabletSeq(4));
    assert_eq!(updated[0].before.cpu_delta.unwrap().usage_seconds, Ok(2.0));
    assert_eq!(updated[0].after.cpu_delta.unwrap().usage_seconds, Ok(1.25));
    assert_eq!(updated[1].before.restart_delta, Ok(1));
    assert_eq!(updated[1].before.cpu_delta, Err(Gap::Restarted));
    assert_eq!(updated[1].after.restart_delta, Ok(0));
    assert_eq!(updated[1].after.cpu_delta, Ok(second));
    assert_eq!(original[1].before.restart_delta, Ok(0));

    let one_window = MetricBudget {
        max_bytes: 24 * 1024,
        ..exact
    };
    for window in [range(10, 13), range(12, 15)] {
        links
            .read_batch(&groups, &pool, window, one_window)
            .unwrap();
    }
    for low in [
        one_window,
        MetricBudget {
            max_samples: 35,
            ..exact
        },
        MetricBudget {
            max_series: 11,
            ..exact
        },
        MetricBudget {
            timeout: Duration::ZERO,
            ..exact
        },
    ] {
        assert_eq!(
            links.compare_batch(&groups, &pool, 10, 12, 14, low),
            Err(LinkError::Budget)
        );
    }
}

#[test]
fn an_extra_scraper_and_a_missing_endpoint_are_local_to_their_windows() {
    let (_root, mut pool) = setup();
    let history = history();
    let links = DiagnosticLinks::for_pods(OWNER, &history, CPU, BINDINGS).unwrap();
    let [[u, p, t, w, l, r], _] = seed_pair(&mut pool);
    let labels = &[("container_id", RUNTIME), ("replica", "b")];
    let other_periods = define(&mut pool, OWNER, PERIODS, labels);
    let other_memory = define(&mut pool, OWNER, WORKING, labels);
    let points = [
        (other_periods.series_id, 11, 44.0),
        (other_memory.series_id, 11, 48.0),
        (u, 14, 2.75),
        (p, 14, 60.0),
        (t, 14, 6.0),
        (w, 14, 64.0),
        (l, 14, 128.0),
        (r, 14, 3.0),
    ];
    write(&mut pool, vec![other_periods, other_memory], &points, true);
    let app = named("app");
    let side = named(SIDE);
    let groups: [&[SourceGrant<'_>]; 2] = [&app, &side];
    let pairs = links
        .compare_batch(&groups, &pool, 10, 12, 14, MAX)
        .unwrap();
    assert_eq!(
        pairs[0].before.cpu_delta,
        Err(Gap::CpuCounter(PERIODS.resource, CpuGap::SeriesChanged))
    );
    assert_eq!(
        pairs[0].before.memory().unwrap()[0].fraction,
        Err(ContainerGap::Ambiguous)
    );
    assert_eq!(
        pairs[0].after.cpu_delta.unwrap().throttled_fraction,
        Ok(0.125)
    );
    assert_eq!(pairs[0].after.memory().unwrap()[1].fraction, Ok(0.5));
    assert_eq!(pairs[1].before.cpu_delta.unwrap().usage_seconds, Ok(1.25));
    assert_eq!(pairs[1].after.restart_delta, Err(ContainerGap::Missing));
    let missing = links
        .compare_batch(&groups, &pool, 10, 11, 12, MAX)
        .unwrap();
    for view in [&missing[1].before, &missing[1].after] {
        assert_eq!(view.restart_delta, Err(ContainerGap::Missing));
        assert_eq!(
            view.cpu_delta,
            Err(Gap::RestartCounter(ContainerGap::Missing))
        );
    }
}

#[test]
fn every_grant_must_still_cover_both_windows_before_any_lookup() {
    let (_root, mut pool) = setup();
    let history = history();
    let links = DiagnosticLinks::for_pods(OWNER, &history, CPU, BINDINGS).unwrap();
    seed_pair(&mut pool);
    let app = named("app");
    let side = named(SIDE);
    let missing = named("missing");
    links
        .compare_batch(&[&app, &side], &pool, 10, 11, 12, MAX)
        .unwrap();
    for i in 0..side.len() {
        for only in [range(10, 12), range(11, 13)] {
            let mut revoked = side;
            revoked[i].grant.window = only;
            assert_eq!(
                links.compare_batch(&[&missing, &revoked], &pool, 10, 11, 12, MAX),
                Err(LinkError::Forbidden)
            );
        }
    }
    let mut duplicate = side;
    duplicate[5] = duplicate[4];
    for invalid in [&side[..5], &duplicate[..]] {
        assert_eq!(
            links.compare_batch(&[&app, invalid], &pool, 10, 11, 12, MAX),
            Err(LinkError::Forbidden)
        );
    }
    for (pod_uid, tablet) in [(NEW.pod_uid, TABLET), (OLD.pod_uid, TabletId(2))] {
        let mut foreign = side;
        for source in &mut foreign {
            source.grant.pod_uid = pod_uid;
            source.grant.tablet = tablet;
        }
        assert_eq!(
            links.compare_batch(&[&app, &foreign], &pool, 10, 11, 12, MAX),
            Err(LinkError::Forbidden)
        );
    }
    assert_eq!(
        links.compare_batch(&[&app, &side, &app], &pool, 10, 11, 12, MAX),
        Err(LinkError::InvalidInput)
    );
    for split in [9, 10, 12, 13] {
        assert_eq!(
            links.compare_batch(&[&app], &pool, 10, split, 12, MAX),
            Err(LinkError::InvalidInput)
        );
    }
    let mut wide = app;
    for source in &mut wide {
        source.grant.window = range(0, 86_400_001);
    }
    assert_eq!(
        links.compare_batch(&[&wide], &pool, 0, 43_200_000, 86_400_000, MAX),
        Err(LinkError::Budget)
    );
}
