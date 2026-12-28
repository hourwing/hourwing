// SPDX-License-Identifier: Apache-2.0

use super::super::estimate::compare_estimate;
use super::*;

#[test]
fn preview_preserves_holes_and_charges_shared_parts_again_between_grants() {
    let mut store = Restart::segmented();
    let history = timeline();
    let bytes = GETS.iter().map(|&seq| store.expected[seq - 1].1).sum();
    let mut exact = SEGMENT_BUDGET;
    exact.metrics.objects = ArchiveBudget {
        parts: GETS.len(),
        bytes,
    };
    // Four live catalog entries for each of two checks per recovered part.
    exact.metrics.receipts.max_snapshot_parts = 4 * GETS.len();
    exact.metrics.receipts.batch.window.max_parts = GETS.len() / 2;
    exact.metrics.receipts.batch.window.max_backfill_bytes = bytes / 2;
    // Count both series before merging, including the no-sample interval.
    exact.metrics.receipts.batch.query.max_candidates = 2 + 2 + 3 + 2;
    exact.metrics.receipts.total.max_candidates = 5 * 2 + 5 * 2 + 7 * 3 + 5 * 2;
    let prepare = |budget| {
        ColdPodMetricsRead::prepare_segments(
            &store.pool,
            &CLOCK,
            &history,
            &grants(),
            span(),
            budget,
        )
        .unwrap()
    };
    for case in 0..7 {
        let mut short = exact;
        match case {
            0 => short.metrics.objects.parts -= 1,
            1 => short.metrics.objects.bytes -= 1,
            2 => short.metrics.receipts.max_snapshot_parts -= 1,
            3 => short.metrics.receipts.batch.window.max_parts -= 1,
            4 => short.metrics.receipts.batch.window.max_backfill_bytes -= 1,
            5 => short.metrics.receipts.batch.query.max_candidates -= 1,
            _ => short.metrics.receipts.total.max_candidates -= 1,
        }
        assert!(prepare(short).estimate(&store.pool).is_err(), "case {case}");
    }
    let plan = prepare(exact);
    let estimate = plan.estimate(&store.pool).unwrap();
    store.expect_gets(&[]);
    assert_eq!(estimate.requested, span().window.range);
    assert_eq!(estimate.segments.len(), 4);
    assert_eq!(estimate.total.gets, GETS.len() as u64);
    assert_eq!(estimate.total.bytes, bytes as u64);
    assert_eq!(
        estimate.unconfirmed_ranges().collect::<Vec<_>>(),
        [
            TimeRange::inclusive(9, 9).unwrap(),
            window(NEW).range,
            TimeRange::inclusive(40, 40).unwrap(),
        ]
    );
    let out = store.read_segments(plan).unwrap();
    store.expect_gets(GETS);
    assert_eq!(estimate.recovery, out.recovery);
    assert_eq!(estimate.query, out.query);
    assert!(estimate.unconfirmed_ranges().eq(out.unconfirmed_ranges()));
    assert_eq!(estimate.segments.len(), out.segments.len());
    for (cost, segment) in estimate.segments.into_iter().zip(&out.segments) {
        compare_estimate(cost, &segment.batch);
    }
}

#[test]
fn preview_needs_no_object_and_cannot_extend_the_deadline() {
    let mut store = Restart::segmented();
    let history = timeline();
    let clock = SimClock::new(0);
    let prepare = || {
        ColdPodMetricsRead::prepare_segments(
            &store.pool,
            &clock,
            &history,
            &grants(),
            span(),
            SEGMENT_BUDGET,
        )
        .unwrap()
    };
    fs::remove_file(store.objects.path().join(&store.expected[3].0)).unwrap();
    let plan = prepare();
    let estimate = plan.estimate(&store.pool).unwrap();
    let expired = prepare();
    assert_eq!(expired.estimate(&store.pool).unwrap(), estimate);
    store.expect_gets(&[]);
    assert!(store.read_segments(plan).is_err());
    store.expect_gets(&GETS[..9]);
    clock.advance_ns(SEGMENT_BUDGET.deadline.0);
    assert_eq!(
        expired.estimate(&store.pool).unwrap_err(),
        Error::DeadlineExceeded
    );
    store.expect_gets(&[]);
}
