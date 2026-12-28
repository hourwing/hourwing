// SPDX-License-Identifier: Apache-2.0

use super::super::super::estimate::compare_estimate;
use super::*;

#[test]
fn single_skips_even_the_stat_of_the_exemplar_only_original() {
    let mut store = Restart::segmented_with_first_samples(&[]);
    let history = EntityHistory::build(OWNER, &[OLD, NEW, MOVED], BUILD.max_entity_bytes).unwrap();
    let pool = &store.pool;
    let prepare = |budget| {
        ColdPodMetricsRead::prepare(pool, &history, &policy(OLD), request(OLD), budget).unwrap()
    };
    let plan = prepare(BUDGET);
    let full = plan.estimate(pool).unwrap();
    let only = plan.estimate_samples_only(pool).unwrap();
    assert_eq!(full.total.gets, 4);
    assert_eq!(only.total.gets, 2);
    assert_eq!(
        full.total.bytes - only.total.bytes,
        2 * store.expected[0].1 as u64
    );

    let id = pool.lock().l1_parts(TABLET).unwrap()[0].part_id;
    fs::remove_file(store.root.path().join(l1_part_filename(id))).unwrap();
    assert_eq!(
        plan.estimate(pool).unwrap_err(),
        ColdPodError::from(ContractError::StorageIo(
            "cold Pod metadata unavailable".into()
        ))
    );
    assert_eq!(plan.estimate_samples_only(pool).unwrap(), only);
    let mut exact = BUDGET;
    exact.objects = ArchiveBudget {
        parts: 2,
        bytes: 2 * store.expected[1].1,
    };
    let tight = prepare(exact);
    assert_eq!(tight.estimate_samples_only(pool).unwrap(), only);
    exact.objects.bytes -= 1;
    assert_eq!(
        prepare(exact).estimate_samples_only(pool).unwrap_err(),
        ColdPodError::Cold(ColdWindowError::Index(ColdIndexError::QueryBudget))
    );
    store.expect_gets(&[]);
    let batch = tight
        .read_samples_only(
            pool,
            ReceiptSource {
                local_root: store.projection.path(),
                tier: &mut store.tier,
            },
        )
        .unwrap();
    store.expect_gets(&[2, 2]);
    compare_estimate(only, &batch);
}

#[test]
fn segments_preview_the_same_sample_unions_and_charge_both_phases() {
    let mut store = Restart::segmented_with_first_samples(MIXED);
    let history = timeline();
    let pool = &store.pool;
    let prepare = |budget| {
        ColdPodMetricsRead::prepare_segments(pool, &CLOCK, &history, &grants(), span(), budget)
            .unwrap()
    };
    let plan = prepare(SEGMENT_BUDGET);
    let full = plan.estimate(pool).unwrap();
    let only = plan.estimate_samples_only(pool).unwrap();
    assert_eq!(only.requested, span().window.range);
    assert_eq!(only.segments.len(), 4);
    assert_eq!(only.segments[1].covered_l1, window(EMPTY).range);
    assert_eq!(only.segments[1].total, ObjectReads::default());
    assert_eq!(full.segments[1].total.gets, 2);
    assert_eq!(full.total.gets, GETS.len() as u64);
    assert_eq!(
        full.total.bytes - only.total.bytes,
        2 * store.expected[0].1 as u64
    );
    assert!(only.unconfirmed_ranges().eq(full.unconfirmed_ranges()));

    // Without probes the mixed part cannot be excluded from EMPTY.
    let mut coarse = SEGMENT_BUDGET;
    coarse.metrics.receipts.batch.query.max_index_blocks = 0;
    assert_eq!(prepare(coarse).estimate_samples_only(pool).unwrap(), full);
    coarse.metrics.receipts.batch.window.max_selected_rows = 2 * 4;
    assert_eq!(
        prepare(coarse).estimate_samples_only(pool).unwrap_err(),
        Error::from(ContractError::InvalidArgument("L1 window row limit"))
    );

    let mut exact = SEGMENT_BUDGET;
    exact.metrics.objects = ArchiveBudget {
        parts: SAMPLE_GETS.len(),
        bytes: SAMPLE_GETS.iter().map(|&i| store.expected[i - 1].1).sum(),
    };
    assert_eq!(only.total.gets, exact.metrics.objects.parts as u64);
    assert_eq!(only.total.bytes, exact.metrics.objects.bytes as u64);
    exact.metrics.receipts.max_snapshot_parts = 4 * SAMPLE_GETS.len();
    // One reference in FIRST, two in MIDDLE and two sharing one part in MOVED.
    exact.metrics.receipts.total.max_candidates = 5 + 7 * 2 + 5 * 2;
    for case in 0..4 {
        let mut short = exact;
        match case {
            0 => short.metrics.objects.parts -= 1,
            1 => short.metrics.objects.bytes -= 1,
            2 => short.metrics.receipts.max_snapshot_parts -= 1,
            _ => short.metrics.receipts.total.max_candidates -= 1,
        }
        assert_eq!(
            prepare(short).estimate_samples_only(pool).unwrap_err(),
            Error::Pod(ColdPodError::Cold(ColdWindowError::Index(
                ColdIndexError::QueryBudget
            ))),
            "case {case}"
        );
    }
    let tight = prepare(exact);
    assert!(tight.estimate(pool).is_err());
    assert_eq!(tight.estimate_samples_only(pool).unwrap(), only);
    store.expect_gets(&[]);
    let out = tight
        .read_samples_only(
            pool,
            ReceiptSource {
                local_root: store.projection.path(),
                tier: &mut store.tier,
            },
        )
        .unwrap();
    store.expect_gets(SAMPLE_GETS);
    assert_eq!(only.recovery, out.recovery);
    assert_eq!(only.query, out.query);
    assert!(only.unconfirmed_ranges().eq(out.unconfirmed_ranges()));
    assert_eq!(only.segments.len(), out.segments.len());
    for (cost, segment) in only.segments.into_iter().zip(&out.segments) {
        compare_estimate(cost, &segment.batch);
    }
}

#[test]
fn metadata_only_previews_reject_directory_replacement_and_expiry() {
    let store = Restart::segmented_with_first_samples(MIXED);
    let history = timeline();
    let clock = SimClock::new(0);
    let pool = &store.pool;
    let single =
        ColdPodMetricsRead::prepare(pool, &history, &policy(MOVED), request(MOVED), BUDGET)
            .unwrap();
    let segments = ColdPodMetricsRead::prepare_segments(
        pool,
        &clock,
        &history,
        &grants(),
        span(),
        SEGMENT_BUDGET,
    )
    .unwrap();
    // Both plans include the last part. Neither needs a valid body or object.
    let id = pool.lock().l1_parts(TABLET).unwrap()[3].part_id;
    let path = store.root.path().join(l1_part_filename(id));
    let saved = path.with_extension("saved");
    fs::rename(&path, &saved).unwrap();
    assert_eq!(
        segments.estimate_samples_only(pool).unwrap_err(),
        Error::from(ContractError::StorageIo(
            "cold Pod metadata unavailable".into()
        ))
    );
    fs::write(&path, vec![0; store.expected[3].1]).unwrap();
    fs::remove_file(store.objects.path().join(&store.expected[3].0)).unwrap();
    let last = single.estimate_samples_only(pool).unwrap();
    assert_eq!(last.query.gets, 1);
    assert_eq!(
        segments.estimate_samples_only(pool).unwrap().segments[3],
        last
    );
    fs::rename(saved, path).unwrap();
    append(
        &mut pool.lock(),
        OWNER.scope,
        &[LATER],
        &[(LATER, 39)],
        false,
    );
    assert_eq!(
        single.estimate_samples_only(pool).unwrap_err(),
        ColdPodError::StaleSnapshot
    );
    assert_eq!(
        segments.estimate_samples_only(pool).unwrap_err(),
        Error::Pod(ColdPodError::StaleSnapshot)
    );
    clock.advance_ns(SEGMENT_BUDGET.deadline.0);
    assert_eq!(
        segments.estimate_samples_only(pool).unwrap_err(),
        Error::DeadlineExceeded
    );
    store.expect_gets(&[]);
}
