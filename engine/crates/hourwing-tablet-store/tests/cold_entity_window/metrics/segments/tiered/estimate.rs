// SPDX-License-Identifier: Apache-2.0

use super::super::super::estimate::compare_estimate;
use super::*;

#[test]
fn preview_then_read_shared_parts_across_empty_and_repeated_grants() {
    let data = Tiered::new();
    let history = timeline();
    let expected = data.reads(READS);
    let mut exact = budget();
    exact.metrics.receipts.max_snapshot_parts = 0;
    exact.metrics.receipts.batch.window.max_backfill_bytes = expected.bytes as usize;
    exact.metrics.objects.parts = 8;
    let pool = &data.store.pool;
    let receipts = data.receipts.len();
    let plan = data.plan(&history, exact).unwrap();
    let preview = plan.estimate_tiered(pool, receipts).unwrap();
    assert_eq!(plan.estimate_tiered(pool, receipts).unwrap(), preview);
    assert_eq!(preview.samples, preview.archive);
    let cost = preview.archive;
    assert_eq!(cost.requested, span().window.range);
    assert_eq!(cost.recovery, ObjectReads::default());
    assert_eq!(cost.query, expected);
    assert_eq!(cost.total, expected);
    assert_eq!(cost.segments.len(), 4);
    for case in 0..6 {
        let mut short = exact;
        match case {
            0 => short.metrics.receipts.batch.window.max_backfill_bytes -= 1,
            1 => short.metrics.objects.bytes = expected.bytes as usize - 1,
            2 => short.metrics.objects.parts = 4,
            3 => short.metrics.receipts.batch.window.max_part_bytes = 1,
            4 => short.metrics.receipts.batch.window.max_parts = 4,
            _ => short.metrics.receipts.total.max_candidates = 4,
        }
        let limited = data.plan(&history, short).unwrap();
        assert!(
            limited.estimate_tiered(pool, receipts).is_err(),
            "case {case}"
        );
    }
    data.store.expect_gets(&[]);
    let out = plan.read_tiered(pool, data.source()).unwrap();
    data.store.expect_gets(READS);
    assert_eq!(out.query, expected);
    assert!(cost.unconfirmed_ranges().eq(out.unconfirmed_ranges()));
    assert_eq!(cost.segments.len(), out.segments.len());
    assert!(out.segments[1]
        .batch
        .metrics
        .iter()
        .all(|metric| metric.samples.is_empty()));
    for (estimate, segment) in cost.segments.into_iter().zip(&out.segments) {
        compare_estimate(estimate, &segment.batch);
    }
}

#[test]
fn exemplar_only_archive_is_not_a_sample_candidate() {
    // Defining SHARED publishes an exemplar at 13 even without samples.
    let data = Tiered::with_first_samples(&[]);
    let history = timeline();
    let plan = data.plan(&history, budget()).unwrap();
    let preview = plan
        .estimate_tiered(&data.store.pool, data.receipts.len())
        .unwrap();
    assert_eq!(preview.samples.segments[1].covered_l1, window(EMPTY).range);
    assert_eq!(preview.samples.segments[1].total, ObjectReads::default());
    assert_eq!(preview.samples.total, data.reads(&[2, 4]));
    assert_eq!(preview.archive.segments[1].total, data.reads(&[1]));
    data.store.expect_gets(&[]);
    let out = plan.read_tiered(&data.store.pool, data.source()).unwrap();
    data.store.expect_gets(&[1, 2, 4]);
    assert_eq!(preview.archive.total, out.query);
    compare_estimate(preview.archive.segments[1], &out.segments[1].batch);
}

#[test]
fn samples_only_skips_exemplar_additions_and_reads_shared_parts_once() {
    // Part 1 always has SHARED's exemplar at 13. Its samples decide
    // whether it belongs in the sample union, even for a mixed part.
    compare_sample_batch(&[], &[2, 3]);
    compare_sample_batch(&[(DIFFERENT_POD, 13)], &[2, 3]);
    compare_sample_batch(&[(SHARED, 13)], &[1, 2, 3]);
}

fn compare_sample_batch(first: &[(SeriesId, i64)], expected: &[usize]) {
    use hourwing_tablet_store::store_pool::cold_index::ColdL1Scope;

    // Part 2 has SHARED, part 3 has both IDs and part 4 is unrelated.
    let data = Tiered::with_first_samples(first);
    let pool = &data.store.pool;
    let request = at_cut(6).0.window;
    let grants = BTreeMap::from([(SHARED, request), (SIMILAR, request)]);
    let ids = [SIMILAR, SHARED];
    let limits = budget().metrics.receipts.batch;
    let index = pool
        .lock()
        .build_cold_window_index(
            ColdL1Scope {
                tablet_id: TABLET,
                scope_id: OWNER.scope,
                watermark: request.watermark,
            },
            BUILD.index,
        )
        .unwrap();
    let view = pool
        .lock()
        .open_read_view(TABLET, OWNER.scope, request.watermark)
        .unwrap();
    let old = index
        .query_tiered_batch_samples(pool, &grants, &ids, request, data.source(), limits)
        .unwrap();
    data.store.expect_gets(&[1, 2, 3]);
    assert_eq!(old.candidates, 5);
    assert_eq!(old.l1.backfill_bytes as u64, data.reads(&[1, 2, 3]).bytes);

    let new = index
        .query_tiered_batch_samples_only(pool, &grants, &ids, request, data.source(), limits)
        .unwrap();
    data.store.expect_gets(expected);
    assert_eq!(new.l1.exemplar_additions, 0);
    assert_eq!(new.l1.archive_bindings, expected.len());
    assert_eq!(new.candidates, expected.len() + 1);
    assert_eq!(old.candidates, new.candidates + old.l1.exemplar_additions);
    assert_eq!(new.l1.backfill_bytes as u64, data.reads(expected).bytes);
    assert_eq!(new.watermark, old.watermark);
    assert_eq!(new.watermark, view.watermark());
    assert_eq!(new.series, old.series);
    assert_eq!(new.series.len(), ids.len());
    for (item, id) in new.series.iter().zip(ids) {
        assert_eq!(item.series_id, id);
        assert_eq!(
            item.samples,
            view.query_series_samples(id, request.range).unwrap()
        );
    }
}

#[test]
fn metadata_errors_are_redacted_and_stale_or_expired_previews_fail_closed() {
    let data = Tiered::new();
    let history = timeline();
    let clock = SimClock::new(0);
    let (req, policy) = at_cut(6);
    let pool = &data.store.pool;
    let plan = ColdPodMetricsRead::prepare_segments(pool, &clock, &history, &policy, req, budget())
        .unwrap();
    let preview = || plan.estimate_tiered(pool, data.receipts.len());
    let id = pool
        .lock()
        .l1_parts(TABLET)
        .unwrap()
        .into_iter()
        .find(|part| part.min_origin.tablet_seq == 4)
        .unwrap()
        .part_id;
    let path = data.store.root.path().join(l1_part_filename(id));
    let saved = path.with_extension("saved");
    fs::rename(&path, &saved).unwrap();
    assert_eq!(
        preview().unwrap_err(),
        Error::from(ContractError::StorageIo(
            "cold Pod metadata unavailable".into()
        ))
    );
    // A same-length invalid original and an absent object still allow a
    // metadata preview. Neither body is evidence of a successful read.
    fs::write(&path, vec![0; data.store.expected[3].1]).unwrap();
    fs::remove_file(data.store.objects.path().join(&data.store.expected[3].0)).unwrap();
    assert_eq!(preview().unwrap().archive.total, data.reads(READS));
    fs::rename(saved, path).unwrap();
    // A durable-only definition forks the directory without advancing the cut.
    append(
        &mut pool.lock(),
        OWNER.scope,
        &[LATER],
        &[(LATER, 31)],
        false,
    );
    assert_eq!(
        preview().unwrap_err(),
        Error::Pod(ColdPodError::StaleSnapshot)
    );
    clock.advance_ns(budget().deadline.0);
    assert_eq!(preview().unwrap_err(), Error::DeadlineExceeded);
    data.store.expect_gets(&[]);
}
