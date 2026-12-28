// SPDX-License-Identifier: Apache-2.0
//! Keep the publisher's verified receipts. Newer writes in this same pool
//! must change only the explicit tiered result at the new committed cut.

#[path = "tiered/estimate.rs"]
mod estimate;
#[path = "tiered/samples_only.rs"]
mod samples_only;

use super::*;
use hourwing_tablet_contract::Clock;
use std::sync::atomic::{AtomicBool, Ordering};

const READS: &[usize] = &[1, 1, 1, 2, 4];

fn budget() -> ColdPodMetricsSegmentBudget {
    let mut budget = SEGMENT_BUDGET;
    budget.metrics.build.index.max_catalog_parts = 15;
    budget.metrics.build.max_staging_rows = 30;
    // Five scans before the last segment, then room to pin the whole pool.
    budget.metrics.receipts.batch.window.max_parts = 10;
    budget.max_samples = 11;
    budget
}

fn at_cut(seq: u64) -> (ColdPodMetricsRequest<'static>, Vec<ColdPodRequest<'static>>) {
    let mut req = span();
    req.window.watermark.committed_seq = TabletSeq(seq);
    let mut policy = grants();
    for grant in &mut policy {
        grant.window.watermark = req.window.watermark;
    }
    (req, policy)
}

struct Tiered {
    store: Restart,
    receipts: BTreeMap<u64, ArchivedPart>,
}

impl Tiered {
    fn new() -> Self {
        Self::with_first_samples(&[
            (SHARED, 9),
            (SHARED, 10),
            (SHARED, 19),
            (SHARED, 20),
            (SIMILAR, 11),
            (SIMILAR, 18),
            (SIMILAR, 23),
            (DIFFERENT_POD, 12),
            (DIFFERENT_UID, 15),
        ])
    }

    fn with_first_samples(rows: &[(SeriesId, i64)]) -> Self {
        let root = tempdir().unwrap();
        let mut pool = open(&root, None);
        append(
            &mut pool,
            OWNER.scope,
            &[SHARED, SIMILAR, DIFFERENT_POD, DIFFERENT_UID],
            rows,
            true,
        );
        seal(&mut pool);
        append(
            &mut pool,
            OWNER.scope,
            &[],
            &[(SHARED, 14), (SHARED, 19)],
            true,
        );
        seal(&mut pool);
        append(
            &mut pool,
            OWNER.scope,
            &[],
            &[(SHARED, 24), (SIMILAR, 28)],
            true,
        );
        seal(&mut pool);
        append_moved(&mut pool);
        seal(&mut pool);
        let published = Store::archive(root, pool);
        let receipts = published.receipts.clone();
        let store = Restart::from_store(published);
        {
            let mut pool = store.pool.lock();
            append(
                &mut pool,
                OWNER.scope,
                &[],
                &[(SHARED, 19), (SIMILAR, 16), (SIMILAR, 18)],
                true,
            );
            assert_eq!(pool.sim_step_checkpoint_l0().unwrap().len(), 1);
            append(
                &mut pool,
                OWNER.scope,
                &[],
                &[
                    (SIMILAR, 11),
                    (SHARED, 19),
                    (SHARED, 20),
                    (MOVED_REQUESTS, 31),
                    (MOVED_TOTAL, 34),
                    (MOVED_REQUESTS, 45),
                ],
                true,
            );
            // Durable only. Neither replacements nor a new point in the
            // otherwise empty placement may appear at the committed cut.
            append(
                &mut pool,
                OWNER.scope,
                &[],
                &[(SHARED, 10), (SIMILAR, 12), (MOVED_REQUESTS, 31)],
                false,
            );
            let fence = pool.tablet_fence_state(TABLET).unwrap();
            assert_eq!(
                (fence.committed_seq, fence.durable_seq),
                (TabletSeq(6), TabletSeq(7))
            );
        }
        Self { store, receipts }
    }

    fn source(&self) -> ColdWindowSource<'_, Metered> {
        ColdWindowSource {
            local_root: self.store.projection.path(),
            tier: &self.store.tier,
            receipts: &self.receipts,
        }
    }

    fn plan<'a>(
        &self,
        history: &'a EntityHistory,
        limits: ColdPodMetricsSegmentBudget,
    ) -> Result<ColdPodMetricsSegmentRead<'a>, Error> {
        let (req, policy) = at_cut(6);
        ColdPodMetricsRead::prepare_segments(
            &self.store.pool,
            &CLOCK,
            history,
            &policy,
            req,
            limits,
        )
    }

    fn read<'a>(
        &self,
        history: &'a EntityHistory,
        limits: ColdPodMetricsSegmentBudget,
    ) -> Result<ColdPodMetricsSegments<'a>, Error> {
        self.plan(history, limits)?
            .read_tiered(&self.store.pool, self.source())
    }

    fn reads(&self, seqs: &[usize]) -> ObjectReads {
        ObjectReads {
            gets: seqs.len() as u64,
            bytes: seqs
                .iter()
                .map(|&i| self.store.expected[i - 1].1 as u64)
                .sum(),
        }
    }
}

#[test]
fn every_committed_winner_matches_one_full_view_across_gaps_and_changed_ids() {
    let mut data = Tiered::new();
    let history = timeline();
    let (req, _) = at_cut(6);
    let cut = req.window.watermark;
    let view = data
        .store
        .pool
        .lock()
        .open_read_view(TABLET, OWNER.scope, cut)
        .unwrap();
    assert_eq!(view.watermark(), cut);
    for id in [SHARED, SIMILAR] {
        assert!(!view
            .query_series_samples(id, window(NEW).range)
            .unwrap()
            .is_empty());
    }
    // The other UID reused the same IP. Its object may be unavailable.
    fs::remove_file(data.store.objects.path().join(&data.store.expected[2].0)).unwrap();
    let before = data.store.tier.cache_stats().unwrap();
    let out = data.read(&history, budget()).unwrap();
    let after = data.store.tier.cache_stats().unwrap();
    data.store.expect_gets(READS);
    assert_eq!(out.query, data.reads(READS));
    assert_eq!(out.recovery, ObjectReads::default());
    assert_eq!(after.object_gets - before.object_gets, out.query.gets);
    assert_eq!(after.fetched_bytes - before.fetched_bytes, out.query.bytes);
    assert_eq!(data.store.tier.cached_bytes(), 0);
    assert_eq!(out.manifest_seq, data.store.pool.lock().manifest_seq());
    assert_eq!(out.request.window.watermark, cut);
    assert_eq!(
        out.unconfirmed_ranges().collect::<Vec<_>>(),
        [
            TimeRange::inclusive(9, 9).unwrap(),
            window(NEW).range,
            TimeRange::inclusive(40, 40).unwrap(),
        ]
    );
    let paths: [(_, _, &[usize]); 4] = [
        (FIRST, [SIMILAR, SHARED], &[1]),
        (EMPTY, [SIMILAR, SHARED], &[1]),
        (MIDDLE, [SIMILAR, SHARED], &[1, 2]),
        (MOVED, [MOVED_TOTAL, MOVED_REQUESTS], &[4]),
    ];
    assert_eq!(out.segments.len(), paths.len());
    for (segment, (path, ids, parts)) in out.segments.iter().zip(paths) {
        let batch = &segment.batch;
        assert_eq!(segment.placement, path);
        let range = window(path).range;
        assert_eq!(batch.covered_l1.range, range);
        assert_eq!(batch.covered_l1.watermark, cut);
        assert_eq!(batch.query, data.reads(parts));
        assert_eq!(batch.recovery, ObjectReads::default());
        assert_eq!(batch.access.archive_bindings, parts.len());
        assert_eq!(batch.access.local_parts, 0);
        assert_eq!(batch.metrics.len(), 2);
        for ((metric, id), &name) in batch.metrics.iter().zip(ids).zip(req.metrics) {
            assert_eq!((metric.metric, metric.series_id), (name, id));
            assert_eq!(
                metric.samples,
                view.query_series_samples(id, range).unwrap()
            );
        }
    }
    let first = &out.segments[0].batch.metrics;
    assert_eq!(first[0].samples[0].origin.tablet_seq, 6);
    assert_eq!(first[1].samples[0].origin.tablet_seq, 1);
    assert!(out.segments[1]
        .batch
        .metrics
        .iter()
        .all(|m| m.samples.is_empty()));
    let mid = &out.segments[2].batch.metrics;
    assert_eq!(mid[0].samples[1].origin.tablet_seq, 5);
    assert_eq!(mid[1].samples[1].origin.tablet_seq, 6);
    assert_eq!(
        out.segments[3].batch.metrics[1].samples[0]
            .origin
            .tablet_seq,
        6
    );

    // The original restart path still recovers receipts and sees only L1.
    let plan = data.plan(&history, budget()).unwrap();
    let sealed = data.store.read_segments(plan).unwrap();
    data.store.expect_gets(GETS);
    assert_eq!(
        sealed.segments[2].batch.metrics[1].samples[1]
            .origin
            .tablet_seq,
        2
    );
    assert_eq!(
        sealed.segments[3].batch.metrics[1].samples[0]
            .origin
            .tablet_seq,
        4
    );
}

#[test]
fn a_hot_only_tail_needs_no_get_and_keeps_an_empty_metric() {
    let mut data = Tiered::new();
    data.receipts.clear();
    let tail = PodPlacement {
        from_ms: 40,
        until_ms: None,
        ..MOVED
    };
    let history = EntityHistory::build(OWNER, &[tail], BUILD.max_entity_bytes).unwrap();
    let (mut req, _) = at_cut(6);
    req.window.range = TimeRange::inclusive(39, i64::MAX).unwrap();
    let grants = policy(MOVED).map(|g| ColdPodRequest {
        window: req.window,
        ..g
    });
    let mut limits = budget();
    limits.metrics.objects = ArchiveBudget::default();
    limits.max_samples = 1;
    let plan = ColdPodMetricsRead::prepare_segments(
        &data.store.pool,
        &CLOCK,
        &history,
        &grants,
        req,
        limits,
    )
    .unwrap();
    let preview = plan
        .estimate_tiered(&data.store.pool, data.receipts.len())
        .unwrap();
    assert_eq!(preview.samples, preview.archive);
    assert_eq!(preview.archive.total, ObjectReads::default());
    assert_eq!(preview.archive.segments.len(), 1);
    let out = plan.read_tiered(&data.store.pool, data.source()).unwrap();
    assert!(preview
        .archive
        .unconfirmed_ranges()
        .eq(out.unconfirmed_ranges()));
    assert_eq!(
        out.unconfirmed_ranges().collect::<Vec<_>>(),
        [TimeRange::inclusive(39, 39).unwrap()]
    );
    assert_eq!(out.segments.len(), 1);
    let metrics = &out.segments[0].batch.metrics;
    assert!(metrics[0].samples.is_empty());
    assert_eq!(metrics[1].samples[0].timestamp_ms, 45);
    assert_eq!(out.query, ObjectReads::default());
    data.store.expect_gets(&[]);
}

#[test]
fn each_path_needs_both_grants_at_the_current_committed_cut_before_any_io() {
    let data = Tiered::new();
    let history = timeline();
    for omit in 0..grants().len() {
        let (req, mut policy) = at_cut(6);
        policy.remove(omit);
        let result = ColdPodMetricsRead::prepare_segments(
            &data.store.pool,
            &CLOCK,
            &history,
            &policy,
            req,
            budget(),
        )
        .and_then(|plan| plan.read_tiered(&data.store.pool, data.source()));
        assert_eq!(
            result.unwrap_err(),
            Error::Pod(ColdPodError::Entity(EntityError::ScopeMismatch))
        );
    }
    for seq in [5, 7] {
        let (req, policy) = at_cut(seq);
        let result = ColdPodMetricsRead::prepare_segments(
            &data.store.pool,
            &CLOCK,
            &history,
            &policy,
            req,
            budget(),
        )
        .and_then(|plan| plan.read_tiered(&data.store.pool, data.source()));
        assert_eq!(result.unwrap_err(), Error::Pod(ColdPodError::StaleSnapshot));
    }
    let other = Tiered::new();
    let plan = data.plan(&history, budget()).unwrap();
    assert_eq!(
        plan.estimate_tiered(&other.store.pool, other.receipts.len())
            .unwrap_err(),
        Error::Pod(ColdPodError::StaleSnapshot)
    );
    assert_eq!(
        plan.read_tiered(&other.store.pool, other.source())
            .unwrap_err(),
        Error::Pod(ColdPodError::StaleSnapshot)
    );
    data.store.expect_gets(&[]);
    other.store.expect_gets(&[]);
}

#[test]
fn reject_a_wrong_last_receipt_or_object_even_with_all_originals_present() {
    let mut data = Tiered::new();
    let history = timeline();
    let last = data
        .store
        .pool
        .lock()
        .l1_parts(TABLET)
        .unwrap()
        .into_iter()
        .find(|p| p.min_origin.tablet_seq == 4)
        .unwrap()
        .part_id;
    let receipt = data.receipts.remove(&last).unwrap();
    assert!(data.read(&history, budget()).is_err());
    data.store.expect_gets(&READS[..4]);
    let wrong = data.receipts.values().next().unwrap().clone();
    data.receipts.insert(last, wrong);
    assert!(data.read(&history, budget()).is_err());
    data.store.expect_gets(&READS[..4]);

    let path = data.store.objects.path().join(receipt.object_name());
    let mut bytes = fs::read(&path).unwrap();
    bytes[0] ^= 1;
    fs::write(path, bytes).unwrap();
    data.receipts.insert(last, receipt);
    assert!(data.read(&history, budget()).is_err());
    data.store.expect_gets(READS);
}

#[test]
fn deadline_or_directory_fork_at_the_last_get_discards_earlier_winners() {
    let data = Tiered::new();
    let history = timeline();
    let clock = Arc::new(SimClock::new(0));
    let advance = clock.clone();
    data.store.calls.lock().after = Some((
        READS.len(),
        Box::new(move |_| {
            advance.advance_ns(budget().deadline.0);
        }),
    ));
    let (req, policy) = at_cut(6);
    let plan = ColdPodMetricsRead::prepare_segments(
        &data.store.pool,
        clock.as_ref(),
        &history,
        &policy,
        req,
        budget(),
    )
    .unwrap();
    assert_eq!(
        plan.read_tiered(&data.store.pool, data.source())
            .unwrap_err(),
        Error::DeadlineExceeded
    );
    data.store.expect_gets(READS);
    data.store.calls.lock().after = Some((
        READS.len(),
        Box::new(|pool| {
            append(pool, OWNER.scope, &[LATER], &[(LATER, 31)], false);
        }),
    ));
    assert_eq!(
        data.read(&history, budget()).unwrap_err(),
        Error::Pod(ColdPodError::StaleSnapshot)
    );
    data.store.expect_gets(READS);
}

#[test]
fn publication_after_the_last_inner_check_still_invalidates_the_whole_plan() {
    struct Publish<'a> {
        pool: &'a Mutex<Pool>,
        calls: &'a Mutex<Calls>,
        published: AtomicBool,
    }
    impl Clock for Publish<'_> {
        fn now(&self) -> MonoInstant {
            // Only the outer plan consults this clock. All inner checks
            // have finished when it next runs after the last GET.
            if self.calls.lock().gets.len() == READS.len()
                && !self.published.swap(true, Ordering::SeqCst)
            {
                let mut pool = self.pool.try_lock().expect("unexpected pool lock");
                let id = pool.l0_part_ids(TABLET).unwrap()[0];
                pool.sim_step_compact_l0_to_l1(id).unwrap();
            }
            MonoInstant(0)
        }
    }
    let data = Tiered::new();
    let history = timeline();
    let (req, policy) = at_cut(6);
    let before = data.store.pool.lock().manifest_seq();
    let clock = Publish {
        pool: &data.store.pool,
        calls: &data.store.calls,
        published: AtomicBool::new(false),
    };
    let plan = ColdPodMetricsRead::prepare_segments(
        &data.store.pool,
        &clock,
        &history,
        &policy,
        req,
        budget(),
    )
    .unwrap();
    assert_eq!(
        plan.read_tiered(&data.store.pool, data.source())
            .unwrap_err(),
        Error::Pod(ColdPodError::StaleSnapshot)
    );
    assert!(data.store.pool.lock().manifest_seq() > before);
    data.store.expect_gets(READS);
}

#[test]
fn four_get_slots_cover_four_reads_even_when_both_names_share_a_part() {
    let mut data = Tiered::new();
    let history = timeline();
    let (mut req, policy) = at_cut(6);
    req.window.range.max_ts = 19;
    let wanted = &data.store.expected[..2];
    data.receipts.retain(|_, receipt| {
        let name = receipt.object_name();
        wanted.iter().any(|(key, _)| key == &name)
    });
    let mut limits = budget();
    limits.metrics.objects.parts = 4;
    limits.max_samples = 6;
    let plan = ColdPodMetricsRead::prepare_segments(
        &data.store.pool,
        &CLOCK,
        &history,
        &policy,
        req,
        limits,
    )
    .unwrap();
    let out = plan.read_tiered(&data.store.pool, data.source()).unwrap();
    assert_eq!(out.segments.len(), 3);
    assert_eq!(out.query, data.reads(&READS[..4]));
    data.store.expect_gets(&READS[..4]);
}

#[test]
fn charge_all_layers_and_repeated_objects_against_one_plan() {
    let data = Tiered::new();
    let history = timeline();
    let bytes = data.reads(READS).bytes as usize;
    let mut exact = budget();
    exact.metrics.receipts.batch.window.max_backfill_bytes = bytes;
    // The prepared plan retains whole pairs of object reservations.
    exact.metrics.objects.bytes = bytes + bytes % 2;
    exact.metrics.objects.parts = 8;
    let out = data.read(&history, exact).unwrap();
    assert_eq!(out.query, data.reads(READS));
    data.store.expect_gets(READS);
    for case in 0..3 {
        let mut short = exact;
        match case {
            0 => short.metrics.receipts.batch.window.max_backfill_bytes -= 1,
            1 => short.metrics.objects.bytes = bytes - 1,
            _ => short.metrics.receipts.batch.window.max_parts -= 1,
        }
        assert!(data.read(&history, short).is_err(), "case {case}");
        data.store.expect_gets(&READS[..4]);
    }
    let mut short = exact;
    short.max_samples -= 1;
    assert_eq!(data.read(&history, short).unwrap_err(), Error::SampleLimit);
    data.store.expect_gets(READS);

    for case in 0..3 {
        let mut short = exact;
        match case {
            0 => short.metrics.objects.parts = 4,
            1 => short.metrics.receipts.batch.query.max_candidates = 16,
            _ => short.metrics.receipts.total.max_candidates = 16,
        }
        // The middle grant needs a hot pin and two distinct L1 parts.
        // Its aggregate reservation must fail before either GET.
        assert!(data.read(&history, short).is_err(), "case {case}");
        data.store.expect_gets(&READS[..2]);
    }
    for case in 0..6 {
        let mut short = exact;
        match case {
            0 => short.metrics.build.max_entity_bytes = 0,
            1 => short.metrics.build.index.max_catalog_parts -= 1,
            2 => short.metrics.build.max_staging_rows = 0,
            3 => short.metrics.receipts.batch.window.max_selected_rows = 40,
            4 => {
                short.metrics.receipts.batch.window.max_payload_bytes = 4 * size_of::<TimedSample>()
            }
            _ => short.metrics.receipts.total.max_examined_parts = 16,
        }
        assert!(data.read(&history, short).is_err(), "case {case}");
        data.store.expect_gets(&[]);
    }
}

#[test]
fn independent_projection_and_stats_enabled_zero_cache_are_mandatory() {
    let mut data = Tiered::new();
    let history = timeline();
    fs::write(data.store.projection.path().join("local"), b"unexpected").unwrap();
    assert!(data.read(&history, budget()).is_err());
    data.store.projection = tempdir().unwrap();
    for stats in [false, true] {
        let backend = Metered {
            objects: DirectoryObjects::open(data.store.objects.path()).unwrap(),
            pool: Arc::downgrade(&data.store.pool),
            calls: data.store.calls.clone(),
        };
        data.store.tier = if stats {
            ColdTier::start_with_cache_stats(backend, LIMITS.max_part_bytes, 1 << 20).unwrap()
        } else {
            ColdTier::start(backend, LIMITS.max_part_bytes, 0).unwrap()
        };
        assert!(data.read(&history, budget()).is_err());
    }
    data.store.expect_gets(&[]);
}
