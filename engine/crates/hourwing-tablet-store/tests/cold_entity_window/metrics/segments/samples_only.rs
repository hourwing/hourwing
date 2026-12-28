// SPDX-License-Identifier: Apache-2.0
//! Both restart plans use the same reopened pool, without publisher receipts.

#[path = "samples_only/estimate.rs"]
mod estimate;

use super::*;

// Part 1 has a first-segment sample, an exemplar at 13 and a sample
// superseded by part 2 at 19. Part 4 is shared by both moved metrics.
const MIXED: &[(SeriesId, i64)] = &[(SIMILAR, 11), (SHARED, 19)];
const SAMPLE_GETS: &[usize] = &[1, 1, 1, 2, 1, 2, 4, 4];

fn measured(
    store: &Restart,
    entry: &str,
    batches: &[&ColdPodMetrics<'_>],
    parts: &[&[usize]],
) -> ObjectReads {
    // Each interval finishes both phases before the next recovery begins.
    let log = std::mem::take(&mut store.calls.lock().gets);
    let mut rest = log.as_slice();
    let mut total = ObjectReads::default();
    assert_eq!(batches.len(), parts.len());
    for (batch, ids) in batches.iter().zip(parts) {
        let expected: Vec<_> = ids.iter().map(|&i| store.expected[i - 1].clone()).collect();
        for (phase, billed) in [("recovery", batch.recovery), ("query", batch.query)] {
            let (gets, tail) = rest.split_at(ids.len());
            rest = tail;
            let observed = ObjectReads {
                gets: gets.len() as u64,
                bytes: gets.iter().map(|(_, bytes)| *bytes as u64).sum(),
            };
            println!(
                "{entry} {:?} {phase} gets={} encoded_bytes={} key_bytes={gets:?}",
                batch.covered_l1, observed.gets, observed.bytes
            );
            assert_eq!(gets, expected.as_slice());
            assert_eq!(billed, observed);
        }
        assert_eq!(batch.access.archived_parts, ids.len());
        assert_eq!(batch.access.backfill_bytes as u64, batch.query.bytes);
        total.gets += batch.query.gets;
        total.bytes += batch.query.bytes;
    }
    assert!(rest.is_empty());
    total
}

fn compare(
    store: &Restart,
    full: &ColdPodMetrics<'_>,
    only: &ColdPodMetrics<'_>,
    path: PodPlacement<'_>,
) {
    let grant = window(path);
    let view = store
        .pool
        .lock()
        .open_read_view(TABLET, OWNER.scope, grant.watermark)
        .unwrap();
    assert_eq!(view.watermark(), grant.watermark);
    for batch in [full, only] {
        assert_eq!(batch.owner, OWNER);
        assert_eq!(batch.pod_uid, path.pod_uid);
        assert_eq!(batch.covered_l1.watermark, view.watermark());
        assert_eq!(batch.covered_l1.range, grant.range);
        assert_eq!(batch.metrics.len(), 2);
    }
    assert_eq!(only.access.exemplar_additions, 0);
    for (a, b) in full.metrics.iter().zip(&only.metrics) {
        assert_eq!((a.metric, a.series_id), (b.metric, b.series_id));
        assert_eq!(a.samples, b.samples);
        assert_eq!(
            b.samples,
            view.query_series_samples(b.series_id, grant.range).unwrap()
        );
    }
}

#[test]
fn single_skips_an_offline_exemplar_only_part_at_the_same_cut() {
    let mut store = Restart::segmented_with_first_samples(&[]);
    let history = EntityHistory::build(OWNER, &[OLD, NEW, MOVED], BUILD.max_entity_bytes).unwrap();
    let catalog = store.pool.lock().l1_parts(TABLET).unwrap();
    assert_eq!((catalog[0].sample_count, catalog[0].exemplar_count), (0, 1));
    let req = request(OLD);
    let full = store.query(&history, &policy(OLD), req, BUDGET).unwrap();
    measured(&store, "read", &[&full], &[&[1, 2]]);
    fs::remove_file(store.objects.path().join(&store.expected[0].0)).unwrap();
    let mut exact = BUDGET;
    exact.objects = ArchiveBudget {
        parts: 2,
        bytes: 2 * store.expected[1].1,
    };
    let plan =
        ColdPodMetricsRead::prepare(&store.pool, &history, &policy(OLD), req, exact).unwrap();
    // The default preview still needs both parts. It cannot gate this read.
    assert_eq!(
        plan.estimate(&store.pool).unwrap_err(),
        ColdPodError::Cold(ColdWindowError::Index(ColdIndexError::QueryBudget))
    );
    store.expect_gets(&[]);
    let only = plan
        .read_samples_only(
            &store.pool,
            ReceiptSource {
                local_root: store.projection.path(),
                tier: &mut store.tier,
            },
        )
        .unwrap();
    measured(&store, "read_samples_only", &[&only], &[&[2]]);
    compare(&store, &full, &only, OLD);
    assert_eq!(only.metrics[1].samples.len(), 2);
}

impl Restart {
    fn sample_segments<'a>(
        &mut self,
        history: &'a EntityHistory,
        clock: &'a SimClock,
        budget: ColdPodMetricsSegmentBudget,
    ) -> Result<ColdPodMetricsSegments<'a>, Error> {
        ColdPodMetricsRead::prepare_segments(&self.pool, clock, history, &grants(), span(), budget)?
            .read_samples_only(
                &self.pool,
                ReceiptSource {
                    local_root: self.projection.path(),
                    tier: &mut self.tier,
                },
            )
    }
}

#[test]
fn segments_keep_empty_grants_and_charge_the_mixed_part_again_across_grants() {
    let mut store = Restart::segmented_with_first_samples(MIXED);
    let history = timeline();
    let full = store
        .query_segments(&history, &grants(), span(), SEGMENT_BUDGET)
        .unwrap();
    let full_parts: [&[usize]; 4] = [&[1], &[1], &[1, 2], &[4]];
    let only_parts: [&[usize]; 4] = [&[1], &[], &[1, 2], &[4]];
    let mut exact = SEGMENT_BUDGET;
    exact.metrics.objects = ArchiveBudget {
        parts: SAMPLE_GETS.len(),
        bytes: SAMPLE_GETS.iter().map(|&i| store.expected[i - 1].1).sum(),
    };
    exact.max_samples = 7;
    let check = |store: &Restart, entry, out: &ColdPodMetricsSegments<'_>, parts: &[&[usize]]| {
        let batches: Vec<_> = out.segments.iter().map(|s| &s.batch).collect();
        let cost = measured(store, entry, &batches, parts);
        assert_eq!(out.recovery, cost);
        assert_eq!(out.query, cost);
    };
    check(&store, "segments.read", &full, &full_parts);
    let only = store.sample_segments(&history, &CLOCK, exact).unwrap();
    check(&store, "segments.read_samples_only", &only, &only_parts);
    assert_eq!(only.manifest_seq, full.manifest_seq);
    assert_eq!(only.directory_reset_gen, full.directory_reset_gen);
    assert!(only.unconfirmed_ranges().eq(full.unconfirmed_ranges()));
    for ((before, after), path) in full
        .segments
        .iter()
        .zip(&only.segments)
        .zip([FIRST, EMPTY, MIDDLE, MOVED])
    {
        assert_eq!(before.placement, path);
        assert_eq!(after.placement, path);
        compare(&store, &before.batch, &after.batch, path);
    }
    assert!(only.segments[1]
        .batch
        .metrics
        .iter()
        .all(|m| m.samples.is_empty()));
    let winner = only.segments[2].batch.metrics[1].samples.last().unwrap();
    assert_eq!((winner.timestamp_ms, winner.origin.tablet_seq), (19, 2));
    let shared = &only.segments[3].batch;
    assert_eq!(shared.work.candidates, 2 * shared.work.selections);

    for case in 0..2 {
        let mut short = exact;
        if case == 0 {
            short.metrics.objects.parts -= 1;
        } else {
            short.metrics.objects.bytes -= 1;
        }
        assert_eq!(
            store.sample_segments(&history, &CLOCK, short).unwrap_err(),
            Error::Pod(ColdPodError::Cold(ColdWindowError::Index(
                ColdIndexError::QueryBudget
            )))
        );
        store.expect_gets(&SAMPLE_GETS[..6]);
    }
    exact.max_samples -= 1;
    assert_eq!(
        store.sample_segments(&history, &CLOCK, exact).unwrap_err(),
        Error::SampleLimit
    );
    store.expect_gets(SAMPLE_GETS);
}

#[test]
fn no_probes_keeps_the_unverified_mixed_part_even_in_the_empty_segment() {
    let mut store = Restart::segmented_with_first_samples(MIXED);
    let history = timeline();
    let mut coarse = SEGMENT_BUDGET;
    coarse.metrics.receipts.batch.query.max_index_blocks = 0;
    let only = store.sample_segments(&history, &CLOCK, coarse).unwrap();
    store.expect_gets(GETS);
    let empty = &only.segments[1].batch;
    assert_eq!(empty.access.unverified_parts, 2);
    assert_eq!(empty.access.exemplar_additions, 0);
    assert!(empty.metrics.iter().all(|row| row.samples.is_empty()));
    // The first mixed part has two samples and one exemplar. The row
    // allowance is divided evenly between the four confirmed intervals.
    coarse.metrics.receipts.batch.window.max_selected_rows = 2 * 4;
    assert_eq!(
        store.sample_segments(&history, &CLOCK, coarse).unwrap_err(),
        Error::from(ContractError::InvalidArgument("L1 window row limit"))
    );
    store.expect_gets(&[]);
}

#[test]
fn corruption_after_the_last_recovery_aborts_readback_without_a_prefix() {
    let mut store = Restart::segmented_with_first_samples(MIXED);
    let history = timeline();
    let object = store.objects.path().join(&store.expected[3].0);
    let mut bytes = fs::read(&object).unwrap();
    bytes[0] ^= 1;
    store.calls.lock().after = Some((
        SAMPLE_GETS.len() - 1,
        Box::new(move |_| fs::write(object, bytes).unwrap()),
    ));
    assert!(matches!(
        store.sample_segments(&history, &CLOCK, SEGMENT_BUDGET),
        Err(Error::Pod(ColdPodError::Cold(ColdWindowError::Read(
            WindowQueryError::Contract(ContractError::CorruptFormat(_))
        ))))
    ));
    store.expect_gets(SAMPLE_GETS);
}

#[test]
fn last_readback_expiry_or_directory_fork_discards_every_segment() {
    let mut store = Restart::segmented_with_first_samples(MIXED);
    let history = timeline();
    let clock = Arc::new(SimClock::new(0));
    let advance = clock.clone();
    store.calls.lock().after = Some((
        SAMPLE_GETS.len(),
        Box::new(move |_| {
            advance.advance_ns(SEGMENT_BUDGET.deadline.0);
        }),
    ));
    assert_eq!(
        store
            .sample_segments(&history, &clock, SEGMENT_BUDGET)
            .unwrap_err(),
        Error::DeadlineExceeded
    );
    store.expect_gets(SAMPLE_GETS);
    store.calls.lock().after = Some((
        SAMPLE_GETS.len(),
        Box::new(|pool| append(pool, OWNER.scope, &[LATER], &[(LATER, 39)], false)),
    ));
    assert_eq!(
        store
            .sample_segments(&history, &CLOCK, SEGMENT_BUDGET)
            .unwrap_err(),
        Error::Pod(ColdPodError::StaleSnapshot)
    );
    store.expect_gets(SAMPLE_GETS);
}
