// SPDX-License-Identifier: Apache-2.0
//! Keep only the original directory and archived objects across a real
//! reopen. The reference reader does not use Pod history or cold grants.

#[path = "segments/estimate.rs"]
mod estimate;
#[path = "segments/samples_only.rs"]
mod samples_only;
#[path = "segments/tiered.rs"]
mod tiered;

use super::*;
use hourwing_tablet_contract::MonoInstant;
use hourwing_tablet_store::store_pool::cold_index::window::entity::{
    metrics::segments::{
        ColdPodMetricsSegmentBudget, ColdPodMetricsSegmentRead, ColdPodMetricsSegments,
    },
    segments::ColdPodSegmentError as Error,
};

const FIRST: PodPlacement<'static> = PodPlacement {
    until_ms: Some(12),
    ..OLD
};
const EMPTY: PodPlacement<'static> = PodPlacement {
    node_uid: "node-empty",
    from_ms: 12,
    until_ms: Some(14),
    ..OLD
};
const MIDDLE: PodPlacement<'static> = PodPlacement { from_ms: 14, ..OLD };
const MOVED: PodPlacement<'static> = PodPlacement {
    pod: "api-moved",
    instance: "10.0.0.2:80",
    replica_set_uid: "rs-moved",
    node_uid: "node-moved",
    from_ms: 30,
    until_ms: Some(40),
    ..OLD
};
const MOVED_TOTAL: SeriesId = SeriesId(5);
const MOVED_REQUESTS: SeriesId = SeriesId(6);
const MOVED_ONLY: SeriesId = SeriesId(7);
const GETS: &[usize] = &[1, 1, 1, 1, 1, 2, 1, 2, 4, 4];
static CLOCK: SimClock = SimClock::new(0);
const SEGMENT_BUDGET: ColdPodMetricsSegmentBudget = ColdPodMetricsSegmentBudget {
    metrics: ColdPodMetricsBudget {
        build: ColdPodBudget {
            index: ColdIndexBudget {
                // Two independent validators and one shared build.
                max_catalog_parts: 12,
                ..BUILD.index
            },
            ..BUILD
        },
        receipts: BatchReceiptLimits {
            batch: ColdBatchLimits {
                query: ColdQueryBudget {
                    max_examined_parts: 128,
                    max_index_blocks: 128,
                    max_candidates: 32,
                },
                window: WindowLimits {
                    max_series_quota: 32,
                    max_selected_rows: 128,
                    ..LIMITS
                },
                ..BUDGET.receipts.batch
            },
            ..BUDGET.receipts
        },
        ..BUDGET
    },
    max_segments: 4,
    max_samples: 32,
    deadline: MonoInstant(1_000_000),
};

fn timeline() -> EntityHistory {
    EntityHistory::build(
        OWNER,
        &[MOVED, NEW, MIDDLE, EMPTY, FIRST],
        BUILD.max_entity_bytes,
    )
    .unwrap()
}

fn span() -> ColdPodMetricsRequest<'static> {
    let mut req = request(OLD);
    req.window.range = TimeRange::inclusive(9, 40).unwrap();
    req
}

fn grants() -> Vec<ColdPodRequest<'static>> {
    // Neither policy order nor physical ID order defines output order.
    [MOVED, MIDDLE, FIRST, EMPTY]
        .into_iter()
        .flat_map(policy)
        .collect()
}

fn append_moved(pool: &mut Pool) {
    let seq = TabletSeq(4);
    let origin = OriginSeq::new(EPOCH, seq, 0);
    let definitions = [
        (MOVED_TOTAL, "requests_total"),
        (MOVED_REQUESTS, "requests"),
        (MOVED_ONLY, "moved_only"),
    ]
    .map(|(id, metric)| {
        let labels = [
            ("__name__", metric),
            ("cluster", "east"),
            ("instance", MOVED.instance),
            ("namespace", OWNER.namespace),
            ("node_uid", MOVED.node_uid),
            ("pod", MOVED.pod),
            ("pod_uid", MOVED.pod_uid),
        ]
        .map(|(name, value)| CanonicalLabel::new(name, value).unwrap());
        SeriesDef::new(OWNER.scope, id, labels.into(), origin).unwrap()
    });
    let samples = [
        (MOVED_TOTAL, 30),
        (MOVED_TOTAL, 39),
        (MOVED_REQUESTS, 31),
        (MOVED_REQUESTS, 39),
        (MOVED_ONLY, 33),
    ]
    .map(|(series_id, timestamp_ms)| TimedSample {
        series_id,
        timestamp_ms,
        start_timestamp_ms: 0,
        origin,
        value: SampleValue::Float((series_id.0 * 1000) as f64 + timestamp_ms as f64),
    });
    let frame = TabletReplicateFrame {
        tablet_id: TABLET,
        epoch: EPOCH,
        tablet_seq: seq,
        scope_id: OWNER.scope,
        sub_batch_id: SubBatchId(seq.0.into()),
        payload_sha256: [4; 32],
        inline_series_defs: definitions.into(),
        samples: samples.into(),
        exemplars: vec![],
        piggybacked_committed_seq: seq,
    };
    let ack = pool.apply_node_replicate_batch(NodeReplicateBatch {
        frames: vec![frame],
    });
    assert!(matches!(ack.results.as_slice(), [Ok(_)]), "{ack:?}");
}

impl Restart {
    fn segmented() -> Self {
        Self::segmented_with_first_samples(&[
            (SHARED, 9),
            (SHARED, 10),
            (SHARED, 19),
            (SHARED, 20),
            (SHARED, 29),
            (SIMILAR, 11),
            (SIMILAR, 18),
            (SIMILAR, 23),
            (DIFFERENT_POD, 12),
            (DIFFERENT_UID, 15),
        ])
    }

    fn segmented_with_first_samples(rows: &[(SeriesId, i64)]) -> Self {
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
        // Late insert and LWW replacement in just one of the two metrics.
        append(
            &mut pool,
            OWNER.scope,
            &[],
            &[(SHARED, 14), (SHARED, 19)],
            true,
        );
        seal(&mut pool);
        // Only the new UID owns this span at the old Pod's address.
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
        Self::from_store(Store::archive(root, pool))
    }

    fn read_segments<'a>(
        &mut self,
        plan: ColdPodMetricsSegmentRead<'a>,
    ) -> Result<ColdPodMetricsSegments<'a>, Error> {
        plan.read(
            &self.pool,
            ReceiptSource {
                local_root: self.projection.path(),
                tier: &mut self.tier,
            },
        )
    }

    fn query_segments<'a>(
        &mut self,
        history: &'a EntityHistory,
        policy: &[ColdPodRequest<'_>],
        request: ColdPodMetricsRequest<'a>,
        budget: ColdPodMetricsSegmentBudget,
    ) -> Result<ColdPodMetricsSegments<'a>, Error> {
        let plan = ColdPodMetricsRead::prepare_segments(
            &self.pool, &CLOCK, history, policy, request, budget,
        )?;
        self.read_segments(plan)
    }
}

#[test]
fn reopened_segments_follow_the_committed_view_across_reuse_and_id_changes() {
    let mut store = Restart::segmented();
    let history = timeline();
    let req = span();
    let cut = req.window.watermark;
    let view = store
        .pool
        .lock()
        .open_read_view(TABLET, OWNER.scope, cut)
        .unwrap();
    assert_eq!(view.watermark(), cut);
    for id in [SIMILAR, SHARED] {
        assert!(!view
            .query_series_samples(id, window(NEW).range)
            .unwrap()
            .is_empty());
    }
    // A missing object entirely inside the evidence gap must not be needed.
    fs::remove_file(store.objects.path().join(&store.expected[2].0)).unwrap();
    let before = store.tier.cache_stats().unwrap();
    let out = store
        .query_segments(&history, &grants(), req, SEGMENT_BUDGET)
        .unwrap();
    let after = store.tier.cache_stats().unwrap();
    store.expect_gets(GETS);
    assert_eq!(out.segments.len(), 4);
    assert_eq!(out.manifest_seq, store.pool.lock().manifest_seq());
    assert_eq!(
        out.directory_reset_gen,
        store
            .pool
            .lock()
            .tablet_directory_reset_gen(TABLET)
            .unwrap()
    );
    assert_eq!(out.request.window.range, req.window.range);
    assert_eq!(
        out.unconfirmed_ranges().collect::<Vec<_>>(),
        [
            TimeRange::inclusive(9, 9).unwrap(),
            window(NEW).range,
            TimeRange::inclusive(40, 40).unwrap(),
        ]
    );
    let expected: [(_, _, &[usize]); 4] = [
        (FIRST, [SIMILAR, SHARED], &[1][..]),
        (EMPTY, [SIMILAR, SHARED], &[1][..]),
        (MIDDLE, [SIMILAR, SHARED], &[1, 2][..]),
        (MOVED, [MOVED_TOTAL, MOVED_REQUESTS], &[4][..]),
    ];
    let mut total = ObjectReads::default();
    for (segment, (path, ids, parts)) in out.segments.iter().zip(expected) {
        let batch = &segment.batch;
        assert_eq!(segment.placement, path);
        assert_eq!(batch.owner, OWNER);
        assert_eq!(batch.pod_uid, OLD.pod_uid);
        assert_eq!(batch.covered_l1.tablet_id, TABLET);
        assert_eq!(batch.covered_l1.scope_id, OWNER.scope);
        assert_eq!(batch.covered_l1.watermark, cut);
        assert_eq!(batch.covered_l1.range, window(path).range);
        assert_eq!(batch.metrics.len(), 2);
        for ((&metric, id), row) in req.metrics.iter().zip(ids).zip(&batch.metrics) {
            assert_eq!((row.metric, row.series_id), (metric, id));
            assert_eq!(
                row.samples,
                view.query_series_samples(id, window(path).range).unwrap()
            );
        }
        let reads = ObjectReads {
            gets: parts.len() as u64,
            bytes: parts.iter().map(|&i| store.expected[i - 1].1 as u64).sum(),
        };
        assert_eq!(batch.recovery, reads);
        assert_eq!(batch.query, reads);
        assert_eq!(batch.access.archive_bindings, parts.len());
        assert_eq!(batch.access.archived_parts, parts.len());
        assert_eq!(batch.access.local_parts, 0);
        assert_eq!(batch.access.touched_parts, parts.len());
        assert_eq!(batch.access.backfill_bytes, reads.bytes as usize);
        total.gets += reads.gets;
        total.bytes += reads.bytes;

        // Exercise the unchanged full-window contract on each exact grant,
        // including the no-sample path and the switch of physical IDs.
        let full = store
            .query(&history, &policy(path), request(path), BUDGET)
            .unwrap();
        store.expect_gets(&parts.repeat(2));
        assert_eq!(batch.access, full.access);
        assert_eq!(batch.work, full.work);
        assert_eq!(batch.recovery, full.recovery);
        assert_eq!(batch.query, full.query);
        for (actual, expected) in batch.metrics.iter().zip(full.metrics) {
            assert_eq!(actual.series_id, expected.series_id);
            assert_eq!(actual.samples, expected.samples);
        }
    }
    assert_eq!(total.gets, 5);
    assert_eq!(out.recovery, total);
    assert_eq!(out.query, total);
    assert_eq!(after.object_gets - before.object_gets, total.gets);
    assert_eq!(after.fetched_bytes - before.fetched_bytes, total.bytes);
    assert_eq!(store.tier.cached_bytes(), 0);
    assert!(out.segments[1]
        .batch
        .metrics
        .iter()
        .all(|m| m.samples.is_empty()));
    let mid = &out.segments[2].batch;
    assert_eq!(mid.work.candidates, 3 * mid.work.selections);
    let winner = mid.metrics[1].samples.last().unwrap();
    assert_eq!(winner.timestamp_ms, 19);
    assert_eq!(winner.origin.tablet_seq, 2);
    assert_eq!(winner.value, SampleValue::Float(1219.0));
}

#[test]
fn each_metric_needs_its_own_grant_for_every_path_including_empty_ones() {
    let mut store = Restart::segmented();
    let history = timeline();
    for case in 0..10 {
        let mut policy = grants();
        match case {
            0 => {
                // Omit one grant for the empty segment.
                let _ = policy.pop();
            }
            1 => policy[0].window.range.min_ts += 1,
            2 => policy[1].pod_uid = NEW.pod_uid,
            3 => policy[1].owner.namespace = "other",
            4 => policy[0].window.tablet_id = TabletId(2),
            5 => policy[0].window.scope_id = OTHER,
            6 => policy[0].window.watermark.committed_seq = TabletSeq(3),
            7 => policy[0].window.watermark.epoch = Epoch(2),
            8 => policy[0].metric = "requests.*",
            _ => policy.push(policy[1]),
        }
        assert_eq!(
            store
                .query_segments(&history, &policy, span(), SEGMENT_BUDGET)
                .unwrap_err(),
            Error::Pod(ColdPodError::Entity(EntityError::ScopeMismatch)),
            "case {case}"
        );
    }
    // One name only exists on the last path. No intersection in either order.
    for names in [["moved_only", "requests"], ["requests", "moved_only"]] {
        let req = ColdPodMetricsRequest {
            metrics: &names,
            ..span()
        };
        let grants = names.map(|metric| ColdPodRequest {
            metric,
            window: req.window,
            ..policy(OLD)[0]
        });
        assert_eq!(
            store
                .query_segments(&history, &grants, req, SEGMENT_BUDGET)
                .unwrap_err(),
            Error::Pod(ColdPodError::UnknownBinding)
        );
    }
    let conflict = PodPlacement {
        node_uid: "other-node",
        ..MOVED
    };
    let bad = EntityHistory::build(
        OWNER,
        &[FIRST, EMPTY, MIDDLE, NEW, conflict],
        BUILD.max_entity_bytes,
    )
    .unwrap();
    assert_eq!(
        store
            .query_segments(&bad, &grants(), span(), SEGMENT_BUDGET)
            .unwrap_err(),
        Error::Pod(ColdPodError::Entity(EntityError::AmbiguousHistory))
    );
    store.expect_gets(&[]);
}

#[test]
fn an_open_ended_empty_grant_is_confirmed_even_without_an_object() {
    let mut store = Restart::segmented();
    let tail = PodPlacement {
        from_ms: 40,
        until_ms: None,
        ..MOVED
    };
    let history = EntityHistory::build(OWNER, &[tail], BUILD.max_entity_bytes).unwrap();
    let mut req = request(MOVED);
    req.window.range = TimeRange::inclusive(39, i64::MAX).unwrap();
    let grants = policy(MOVED).map(|g| ColdPodRequest {
        window: req.window,
        ..g
    });
    let mut budget = SEGMENT_BUDGET;
    budget.metrics.objects = ArchiveBudget { parts: 0, bytes: 0 };
    budget.max_samples = 0;
    let out = store
        .query_segments(&history, &grants, req, budget)
        .unwrap();
    assert_eq!(out.segments.len(), 1);
    assert_eq!(
        out.segments[0].batch.covered_l1.range,
        TimeRange::inclusive(40, i64::MAX).unwrap()
    );
    assert_eq!(
        out.unconfirmed_ranges().collect::<Vec<_>>(),
        [TimeRange::inclusive(39, 39).unwrap()]
    );
    assert_eq!(out.recovery, ObjectReads::default());
    assert_eq!(out.query, ObjectReads::default());
    store.expect_gets(&[]);
}

#[test]
fn equal_interval_counts_do_not_authorize_two_different_paths() {
    let mut store = Restart::segmented();
    let history = EntityHistory::build(OWNER, &[OLD, NEW, MOVED], BUILD.max_entity_bytes).unwrap();
    // A committed definition at the old alias has no sealed samples. Its
    // single grant cannot be paired with the one at the new alias.
    append(
        &mut store.pool.lock(),
        OWNER.scope,
        &[LATER],
        &[(LATER, 11)],
        true,
    );
    let mut req = span();
    req.metrics = &["moved_only", "later"];
    req.window.watermark.committed_seq = TabletSeq(5);
    let grants = ["later", "moved_only"].map(|metric| ColdPodRequest {
        window: req.window,
        metric,
        ..policy(OLD)[0]
    });
    assert_eq!(
        store
            .query_segments(&history, &grants, req, SEGMENT_BUDGET)
            .unwrap_err(),
        Error::Pod(ColdPodError::UnknownBinding)
    );
    store.expect_gets(&[]);
}

#[test]
fn the_last_missing_object_aborts_recovery_or_readback_without_fallback() {
    let mut store = Restart::segmented();
    let history = timeline();
    let path = store.objects.path().join(&store.expected[3].0);
    let bytes = fs::read(&path).unwrap();
    fs::remove_file(&path).unwrap();
    assert!(store
        .query_segments(&history, &grants(), span(), SEGMENT_BUDGET)
        .is_err());
    store.expect_gets(&GETS[..9]);
    fs::write(&path, bytes).unwrap();
    store.calls.lock().after = Some((9, Box::new(move |_| fs::remove_file(path).unwrap())));
    assert!(store
        .query_segments(&history, &grants(), span(), SEGMENT_BUDGET)
        .is_err());
    store.expect_gets(GETS);
}

#[test]
fn a_reopen_or_a_directory_change_at_the_final_get_discards_all_segments() {
    let mut store = Restart::segmented();
    let history = timeline();
    let plan = ColdPodMetricsRead::prepare_segments(
        &store.pool,
        &CLOCK,
        &history,
        &grants(),
        span(),
        SEGMENT_BUDGET,
    )
    .unwrap();
    let spare = tempdir().unwrap();
    {
        let mut pool = store.pool.lock();
        drop(std::mem::replace(&mut *pool, restore(&spare)));
        *pool = restore(&store.root);
    }
    assert_eq!(
        store.read_segments(plan).unwrap_err(),
        Error::Pod(ColdPodError::StaleSnapshot)
    );
    store.expect_gets(&[]);
    store.calls.lock().after = Some((
        GETS.len(),
        Box::new(|pool| {
            append(pool, OWNER.scope, &[LATER], &[(LATER, 39)], false);
        }),
    ));
    assert!(store
        .query_segments(&history, &grants(), span(), SEGMENT_BUDGET)
        .is_err());
    store.expect_gets(GETS);
    assert_eq!(
        store
            .pool
            .lock()
            .tablet_fence_state(TABLET)
            .unwrap()
            .committed_seq,
        span().window.watermark.committed_seq
    );
}

#[test]
fn an_uncommitted_directory_fork_during_recovery_stops_before_readback() {
    let mut store = Restart::segmented();
    let history = timeline();
    store.calls.lock().after = Some((
        1,
        Box::new(|pool| {
            append(pool, OWNER.scope, &[LATER], &[(LATER, 11)], false);
        }),
    ));
    assert_eq!(
        store
            .query_segments(&history, &grants(), span(), SEGMENT_BUDGET)
            .unwrap_err(),
        Error::Pod(ColdPodError::StaleSnapshot)
    );
    store.expect_gets(&[1]);
}

#[test]
fn a_changed_cut_manifest_or_role_invalidates_all_grants_and_l0_stays_out() {
    let mut store = Restart::segmented();
    let history = timeline();
    let mut req = span();
    let mut grants = grants();
    let mut budget = SEGMENT_BUDGET;
    budget.metrics.build.index.max_catalog_parts = 15;
    let prepare = |store: &Restart,
                   request: ColdPodMetricsRequest<'static>,
                   grants: &[ColdPodRequest<'_>]| {
        ColdPodMetricsRead::prepare_segments(&store.pool, &CLOCK, &history, grants, request, budget)
            .unwrap()
    };
    let plan = prepare(&store, req, &grants);
    append(
        &mut store.pool.lock(),
        OWNER.scope,
        &[],
        &[(MOVED_REQUESTS, 31)],
        true,
    );
    assert_eq!(
        store.read_segments(plan).unwrap_err(),
        Error::Pod(ColdPodError::StaleSnapshot)
    );
    req.window.watermark.committed_seq = TabletSeq(5);
    for grant in &mut grants {
        grant.window.watermark = req.window.watermark;
    }
    let plan = prepare(&store, req, &grants);
    store.pool.lock().sim_step_checkpoint_l0().unwrap();
    assert_eq!(
        store.read_segments(plan).unwrap_err(),
        Error::Pod(ColdPodError::StaleSnapshot)
    );
    store.expect_gets(&[]);
    let plan = prepare(&store, req, &grants);
    let sealed = store.read_segments(plan).unwrap();
    let row = &sealed.segments[3].batch.metrics[1].samples[0];
    assert_eq!((row.timestamp_ms, row.origin.tablet_seq), (31, 4));
    store.expect_gets(GETS);
    let plan = prepare(&store, req, &grants);
    store
        .pool
        .lock()
        .promote_to_primary(TABLET, Epoch(2))
        .unwrap();
    assert_eq!(
        store.read_segments(plan).unwrap_err(),
        Error::Pod(ColdPodError::StaleSnapshot)
    );
    store.expect_gets(&[]);
}

#[test]
fn budgets_charge_repeated_parts_and_both_phases_against_one_allowance() {
    let mut store = Restart::segmented();
    let history = timeline();
    // One broad policy per metric can authorize all four disjoint paths.
    let policy = policy(OLD).map(|g| ColdPodRequest {
        window: span().window,
        ..g
    });
    let first = store
        .query_segments(&history, &policy, span(), SEGMENT_BUDGET)
        .unwrap();
    store.expect_gets(GETS);
    let mut exact = SEGMENT_BUDGET;
    let parts = first.recovery.gets as usize;
    let bytes = first.recovery.bytes as usize;
    exact.metrics.objects = ArchiveBudget {
        parts: 2 * parts,
        bytes: 2 * bytes,
    };
    let limits = &mut exact.metrics.receipts;
    limits.recovery = ArchiveBudget { parts, bytes };
    limits.batch.window.max_parts = parts;
    limits.batch.window.max_backfill_bytes = bytes;
    limits.batch.max_series = 2;
    limits.max_snapshot_parts = 0;
    limits.total = ColdQueryBudget {
        max_examined_parts: 0,
        max_index_blocks: 0,
        max_candidates: 0,
    };
    limits.batch.query = limits.total;
    exact.max_samples = 0;
    for segment in &first.segments {
        let batch = &segment.batch;
        let work = batch.work;
        limits.batch.query.max_candidates += work.candidates / work.selections;
        limits.batch.query.max_examined_parts += batch.access.examined_parts;
        limits.batch.query.max_index_blocks += batch.access.index_blocks;
        limits.total.max_candidates += work.candidates;
        limits.total.max_examined_parts += work.examined_parts;
        limits.total.max_index_blocks += work.index_blocks;
        limits.max_snapshot_parts += work.snapshot_parts;
        exact.max_samples += batch.metrics.iter().map(|m| m.samples.len()).sum::<usize>();
    }
    assert_eq!((parts, exact.max_samples), (5, 9));
    let second = store
        .query_segments(&history, &policy, span(), exact)
        .unwrap();
    assert_eq!(second.query, first.query);
    store.expect_gets(GETS);
    for case in 0..12 {
        let mut short = exact;
        let limits = &mut short.metrics.receipts;
        match case {
            0 => short.metrics.objects.parts -= 1,
            1 => short.metrics.objects.bytes -= 1,
            2 => limits.recovery.parts -= 1,
            3 => limits.recovery.bytes -= 1,
            4 => limits.batch.window.max_parts -= 1,
            5 => limits.batch.window.max_backfill_bytes -= 1,
            6 => limits.max_snapshot_parts -= 1,
            7 => limits.total.max_candidates -= 1,
            8 => limits.total.max_index_blocks -= 1,
            9 => limits.total.max_examined_parts -= 1,
            10 => limits.batch.query.max_candidates -= 1,
            _ => limits.batch.query.max_examined_parts -= 1,
        }
        assert!(
            store
                .query_segments(&history, &policy, span(), short)
                .is_err(),
            "case {case}"
        );
        // The first three batches fit. Neither GET of the fourth can start.
        store.expect_gets(&GETS[..8]);
    }
    exact.max_samples -= 1;
    assert_eq!(
        store
            .query_segments(&history, &policy, span(), exact)
            .unwrap_err(),
        Error::SampleLimit
    );
    store.expect_gets(GETS);
}

#[test]
fn preparation_deadline_and_hidden_reader_costs_are_bounded_before_delivery() {
    let mut store = Restart::segmented();
    let history = timeline();
    for case in 0..6 {
        let mut short = SEGMENT_BUDGET;
        match case {
            0 => short.max_segments -= 1,
            1 => short.metrics.build.index.max_catalog_parts -= 1,
            2 => short.metrics.build.max_entity_bytes = 0,
            3 => short.metrics.build.index.max_index_bytes = 0,
            4 => short.metrics.receipts.batch.window.max_selected_rows = 32,
            _ => short.deadline = MonoInstant(0),
        }
        assert!(
            store
                .query_segments(&history, &grants(), span(), short)
                .is_err(),
            "case {case}"
        );
        store.expect_gets(&[]);
    }
    for case in 0..2 {
        let mut short = SEGMENT_BUDGET;
        let window = &mut short.metrics.receipts.batch.window;
        if case == 0 {
            window.max_payload_bytes = 6 * size_of::<TimedSample>();
        } else {
            window.max_series_quota = 4;
        }
        assert!(store
            .query_segments(&history, &grants(), span(), short)
            .is_err());
        store.expect_gets(&GETS[..2]);
    }

    let clock = Arc::new(SimClock::new(0));
    let advance = clock.clone();
    store.calls.lock().after = Some((
        GETS.len(),
        Box::new(move |_| {
            advance.advance_ns(SEGMENT_BUDGET.deadline.0);
        }),
    ));
    let plan = ColdPodMetricsRead::prepare_segments(
        &store.pool,
        clock.as_ref(),
        &history,
        &grants(),
        span(),
        SEGMENT_BUDGET,
    )
    .unwrap();
    assert_eq!(
        store.read_segments(plan).unwrap_err(),
        Error::DeadlineExceeded
    );
    store.expect_gets(GETS);
}

#[test]
fn an_ambiguous_metric_a_nonempty_projection_or_an_unverified_cache_denies_all() {
    let mut store = Restart::new();
    let history = history();
    let mut req = request(OLD);
    req.metrics = &["requests", "cpu"];
    let mut ambiguous = policy(OLD);
    ambiguous[1].metric = "cpu";
    assert_eq!(
        store
            .query_segments(&history, &ambiguous, req, SEGMENT_BUDGET)
            .unwrap_err(),
        Error::Pod(ColdPodError::MultipleSeries)
    );
    let req = request(OLD);
    fs::write(store.projection.path().join("unexpected"), b"local").unwrap();
    assert!(store
        .query_segments(&history, &policy(OLD), req, SEGMENT_BUDGET)
        .is_err());
    store.projection = tempdir().unwrap();
    for stats in [false, true] {
        let backend = Metered {
            objects: DirectoryObjects::open(store.objects.path()).unwrap(),
            pool: Arc::downgrade(&store.pool),
            calls: store.calls.clone(),
        };
        store.tier = if stats {
            ColdTier::start_with_cache_stats(backend, LIMITS.max_part_bytes, 1 << 20).unwrap()
        } else {
            ColdTier::start(backend, LIMITS.max_part_bytes, 0).unwrap()
        };
        assert!(store
            .query_segments(&history, &policy(OLD), req, SEGMENT_BUDGET)
            .is_err());
    }
    store.expect_gets(&[]);
}
