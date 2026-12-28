// SPDX-License-Identifier: Apache-2.0

#[path = "batch/estimate_read.rs"]
mod estimate_read;
#[path = "batch/preflight.rs"]
mod preflight;
#[path = "batch/samples_only.rs"]
mod samples_only;

use super::*;
use hourwing_tablet_contract::NodeId;
use hourwing_tablet_store::store_pool::cold_index::{
    receipts::batch::{BatchReceiptEstimate, BatchReceiptLimits, RecoveredBatchWindow},
    window::{batch::ColdBatchLimits, ColdWindowIndex},
};
use std::collections::BTreeMap;
use std::mem::size_of;

const BATCH: BatchReceiptLimits = BatchReceiptLimits {
    batch: ColdBatchLimits {
        max_series: 3,
        query: ColdQueryBudget {
            max_examined_parts: 48,
            max_index_blocks: 48,
            max_candidates: 27,
        },
        window: LIMITS.window,
    },
    total: ColdQueryBudget {
        max_examined_parts: 1024,
        max_index_blocks: 1024,
        max_candidates: 512,
    },
    max_snapshot_parts: 162,
    recovery: LIMITS.recovery,
};
const UNION: &[usize] = &[2, 3, 4, 5, 6, 7];
const LATER: SeriesId = SeriesId(4);

fn grants(cut: u64) -> BTreeMap<SeriesId, L1Window> {
    let grant = L1Window {
        range: TimeRange::inclusive(i64::MIN, i64::MAX).unwrap(),
        ..request(cut)
    };
    BTreeMap::from([(A, grant), (B, grant)])
}

fn restarted() -> Store {
    // publish dropped the pool, tier and all receipts. The only retained
    // object information is the oracle's list of expected names and sizes.
    let mut store = Store::reopened(0);
    store.local = tempdir().unwrap();
    store
}

impl Store {
    fn batch_generation(&self) -> (u64, u64) {
        let pool = self.pool.lock();
        (
            pool.manifest_seq(),
            pool.tablet_directory_reset_gen(TABLET).unwrap(),
        )
    }

    fn batch_index(&self, cut: u64) -> ColdWindowIndex {
        let scope = ColdL1Scope {
            tablet_id: TABLET,
            scope_id: TENANT,
            watermark: request(cut).watermark,
        };
        self.pool
            .lock()
            .build_cold_window_index(scope, LIMITS.index)
            .unwrap()
    }

    fn preview(
        &self,
        index: &ColdWindowIndex,
        policy: &BTreeMap<SeriesId, L1Window>,
        ids: &[SeriesId],
        req: L1Window,
        limits: BatchReceiptLimits,
    ) -> Result<BatchReceiptEstimate, ColdWindowError> {
        let before = self.tier.cache_stats();
        let estimate =
            index.estimate_batch_with_receipts(&self.pool.lock(), policy, ids, req, limits);
        self.expect_gets(&[]);
        assert_eq!(self.tier.cache_stats(), before);
        estimate
    }

    fn batch(
        &mut self,
        index: &ColdWindowIndex,
        policy: &BTreeMap<SeriesId, L1Window>,
        ids: &[SeriesId],
        req: L1Window,
        limits: BatchReceiptLimits,
    ) -> Result<RecoveredBatchWindow, ColdWindowError> {
        index.query_batch_with_receipts(
            &self.pool,
            policy,
            ids,
            req,
            ReceiptSource {
                local_root: self.local.path(),
                tier: &mut self.tier,
            },
            limits,
        )
    }

    fn compare_batch(
        &mut self,
        ids: &[SeriesId],
        req: L1Window,
        seqs: &[usize],
        limits: BatchReceiptLimits,
    ) -> RecoveredBatchWindow {
        let cut = req.watermark.committed_seq.0;
        let index = self.batch_index(cut);
        let mut full = L1WindowReader::new(
            self.root.path(),
            &self.tier,
            &self.catalog,
            req,
            LIMITS.window,
        )
        .unwrap()
        .query_window(req)
        .unwrap();
        let policy = grants(cut);
        let preview = self.preview(&index, &policy, ids, req, limits).unwrap();
        let before = self.tier.cache_stats().unwrap();
        let result = self.batch(&index, &policy, ids, req, limits).unwrap();
        let after = self.tier.cache_stats().unwrap();
        let both = seqs.repeat(2);
        self.expect_gets(&both);
        assert_eq!(preview.total, self.reads(&both));
        assert_eq!(preview.recovery, result.recovery);
        assert_eq!(preview.query, result.query);
        assert_eq!(preview.work, result.work);
        assert_eq!(preview.window.candidates, result.window.candidates);
        let expected = self.reads(seqs);
        assert_eq!(result.recovery, expected);
        assert_eq!(result.query, expected);
        assert_eq!(after.object_gets - before.object_gets, expected.gets);
        assert_eq!(after.fetched_bytes - before.fetched_bytes, expected.bytes);
        assert_eq!(self.tier.cached_bytes(), 0);
        let batch = &result.window;
        assert_eq!(batch.access.local_parts, 0);
        assert_eq!(batch.access.touched_parts, seqs.len());
        assert_eq!(batch.access.archive_bindings, seqs.len());
        assert_eq!(batch.access.archived_parts, seqs.len());
        assert_eq!(batch.access.backfill_bytes, expected.bytes as usize);
        assert_eq!(batch.series.len(), ids.len());
        for (row, &id) in batch.series.iter().zip(ids) {
            assert_eq!(row.series_id, id);
            assert_eq!(
                row.samples,
                full.samples.series_samples.remove(&id).unwrap_or_default()
            );
            assert_eq!(
                row.exemplars,
                full.exemplars.remove(&id).unwrap_or_default()
            );
        }
        result
    }
}

#[test]
fn restart_recovers_and_reads_only_the_union_once_per_phase() {
    let mut store = restarted();
    // Out of range, another tenant and beyond the requested cut.
    for seq in [1, 8, 9] {
        store.offline(seq);
    }
    let result = store.compare_batch(&[B, A], request(8), UNION, BATCH);
    let batch = &result.window;
    assert_eq!(batch.candidates, 9);
    assert_eq!(batch.series[0].samples.len(), 2);
    assert_eq!(batch.series[0].exemplars.len(), 1);
    assert_eq!(batch.series[1].samples[0].origin.tablet_seq, 7);
    assert_eq!(batch.series[1].exemplars.len(), 3);
    assert_eq!(store.catalog[5].sample_count, 0);
    assert_eq!(store.catalog[5].exemplar_count, 2);
    // Three full selections. Admission still reserves a further selection
    // for every real try-lock on each side of the six recovery GETs.
    let work = result.work;
    let reserved = 3 + 2 * UNION.len();
    assert_eq!(work.selections, reserved);
    assert_eq!(work.snapshot_parts, 2 * UNION.len() * store.catalog.len());
    assert_eq!(work.candidates, reserved * batch.candidates);
    assert_eq!(work.examined_parts, reserved * batch.access.examined_parts);
    assert_eq!(work.index_blocks, reserved * batch.access.index_blocks);
    // A second request on the same tier still needs both complete GET sets.
    assert_eq!(
        store.compare_batch(&[B, A], request(8), UNION, BATCH),
        result
    );
}

#[test]
fn empty_ids_exemplar_only_hits_and_unverified_candidates_survive_planning() {
    let mut store = restarted();
    let at_one = L1Window {
        range: TimeRange::inclusive(1, 1).unwrap(),
        ..request(3)
    };
    let early = store.compare_batch(&[A, B], at_one, &[3], BATCH);
    assert!(early.window.series[0].samples.is_empty());
    assert!(early.window.series[0].exemplars.is_empty());
    assert_eq!(early.window.series[1].samples.len(), 1);
    let late = L1Window {
        range: at_one.range,
        ..request(8)
    };
    let trace = store.compare_batch(&[B, A], late, &[3, 4, 5], BATCH);
    assert!(trace.window.series[1].samples.is_empty());
    assert_eq!(trace.window.series[1].exemplars.len(), 1);
    let mut empty = BATCH;
    empty.recovery = ArchiveBudget::default();
    empty.max_snapshot_parts = 0;
    let miss = L1Window {
        range: TimeRange::inclusive(300, 400).unwrap(),
        ..request(8)
    };
    let outcome = store.compare_batch(&[A, B], miss, &[], empty);
    assert_eq!(outcome.work.selections, 3);
    assert_eq!(outcome.work.snapshot_parts, 0);

    // Without a bitmap probe, the reader may need both of B's exclusive
    // parts. No series is dropped merely to fit the recovery budget.
    let mut coarse = BATCH;
    coarse.batch.query.max_index_blocks = 0;
    let all = store.compare_batch(&[A], request(8), UNION, coarse);
    assert_eq!(all.window.access.unverified_parts, 5);
    let index = store.batch_index(8);
    let mut hard = BATCH;
    hard.total.max_index_blocks = 0;
    assert_eq!(
        store.preview(&index, &grants(8), &[A], request(8), hard),
        Err(ColdWindowError::Index(ColdIndexError::QueryBudget))
    );
    assert_eq!(
        store.batch(&index, &grants(8), &[A], request(8), hard),
        Err(ColdWindowError::Index(ColdIndexError::QueryBudget))
    );
    store.expect_gets(&[]);
    store.offline(3);
    store.offline(4);
    store.compare_batch(&[A], request(8), &[2, 5, 6, 7], BATCH);
    assert!(store
        .batch(&index, &grants(8), &[A], request(8), coarse)
        .is_err());
    store.expect_gets(&[2, 3]);
}

#[test]
fn exact_aggregate_budgets_and_one_short_refusals_cover_both_phases() {
    let mut store = restarted();
    let baseline = store.compare_batch(&[A, B], request(8), UNION, BATCH);
    let work = baseline.work;
    let mut exact = BATCH;
    exact.total = ColdQueryBudget {
        max_examined_parts: work.examined_parts,
        max_index_blocks: work.index_blocks,
        max_candidates: work.candidates,
    };
    exact.max_snapshot_parts = work.snapshot_parts;
    exact.batch.max_series = 2;
    exact.batch.query.max_examined_parts = baseline.window.access.examined_parts;
    exact.batch.query.max_index_blocks = baseline.window.access.index_blocks;
    exact.batch.query.max_candidates = baseline.window.candidates;
    exact.recovery = ArchiveBudget {
        parts: UNION.len(),
        bytes: baseline.recovery.bytes as usize,
    };
    exact.batch.window.max_parts = UNION.len();
    exact.batch.window.max_part_bytes = UNION
        .iter()
        .map(|&s| store.expected[s - 1].1)
        .max()
        .unwrap();
    exact.batch.window.max_backfill_bytes = baseline.query.bytes as usize;
    exact.batch.window.max_selected_rows = 11;
    // Six in-range floats before last-write-wins, four labeled exemplars
    // and one out-of-range row (charged only to the selected row count).
    exact.batch.window.max_payload_bytes = 6 * size_of::<TimedSample>()
        + ["local", "mixed", "solo", "b"]
            .iter()
            .map(|trace| {
                size_of::<TimedExemplar>()
                    + size_of::<CanonicalLabel>()
                    + "trace_id".len()
                    + trace.len()
            })
            .sum::<usize>();
    assert_eq!(
        store.compare_batch(&[A, B], request(8), UNION, exact),
        baseline
    );
    let index = store.batch_index(8);
    for case in 0..13 {
        let mut short = exact;
        match case {
            0 => short.total.max_examined_parts -= 1,
            1 => short.total.max_index_blocks -= 1,
            2 => short.total.max_candidates -= 1,
            3 => short.max_snapshot_parts -= 1,
            4 => short.recovery.parts -= 1,
            5 => short.recovery.bytes -= 1,
            6 => short.batch.query.max_candidates -= 1,
            7 => short.batch.window.max_parts -= 1,
            8 => short.batch.window.max_backfill_bytes -= 1,
            9 => short.batch.window.max_selected_rows -= 1,
            10 => short.batch.window.max_part_bytes -= 1,
            11 => short.batch.max_series -= 1,
            _ => short.batch.query.max_examined_parts -= 1,
        }
        let preview_error = store
            .preview(&index, &grants(8), &[A, B], request(8), short)
            .expect_err("one short must reject the preview");
        let error = store
            .batch(&index, &grants(8), &[A, B], request(8), short)
            .expect_err("one short must reject the whole batch");
        if case <= 5 {
            // Both the aggregate planning charges and the independent
            // recovery limits reject one below the reservation.
            assert_eq!(preview_error, error, "case {case}");
            assert_eq!(
                error,
                ColdWindowError::Index(ColdIndexError::QueryBudget),
                "case {case}"
            );
        }
        store.expect_gets(&[]);
    }
    let mut short = exact;
    short.batch.window.max_payload_bytes -= 1;
    // Metadata cannot establish either decoded payload or visible series.
    store
        .preview(&index, &grants(8), &[A, B], request(8), short)
        .unwrap();
    assert!(matches!(
        store.batch(&index, &grants(8), &[A, B], request(8), short),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::InvalidArgument("L1 window payload limit")
        )))
    ));
    store.expect_gets(&UNION.repeat(2));
    short = exact;
    short.batch.window.max_series_quota = 1;
    store
        .preview(&index, &grants(8), &[A, B], request(8), short)
        .unwrap();
    assert!(matches!(
        store.batch(&index, &grants(8), &[A, B], request(8), short),
        Err(ColdWindowError::Read(
            WindowQueryError::SeriesQuotaExceeded { .. }
        ))
    ));
    store.expect_gets(&[2, 3, 4, 5, 6, 7, 2]);
}

#[test]
fn every_id_must_be_authorized_and_visible_in_the_same_snapshot_before_get() {
    let mut store = restarted();
    let index = store.batch_index(8);
    let req = request(8);
    let mut policy = grants(8);
    policy.remove(&B);
    let mut read = |policy: &BTreeMap<SeriesId, L1Window>, ids: &[SeriesId], req| {
        store.batch(&index, policy, ids, req, BATCH)
    };
    assert!(read(&policy, &[], req).is_err());
    assert!(read(&policy, &[A, A], req).is_err());
    assert!(read(&policy, &[A, B], req).is_err());
    for wrong in [
        L1Window {
            scope_id: OTHER,
            ..req
        },
        L1Window {
            tablet_id: TabletId(2),
            ..req
        },
        L1Window {
            range: TimeRange::inclusive(0, 0).unwrap(),
            ..req
        },
        request(9),
    ] {
        policy.insert(B, wrong);
        assert!(read(&policy, &[A, B], req).is_err());
    }
    policy.insert(FOREIGN, req);
    assert!(matches!(
        read(&policy, &[A, FOREIGN], req),
        Err(ColdWindowError::Index(ColdIndexError::Storage(
            ContractError::UnknownSeriesId { .. }
        )))
    ));
    assert!(read(&grants(9), &[A, B], request(9)).is_err());
    store.expect_gets(&[]);
    let mut other = restarted();
    assert_eq!(
        other
            .batch(&index, &grants(8), &[A, B], req, BATCH)
            .unwrap_err(),
        ColdWindowError::Index(ColdIndexError::StaleIndex)
    );
    other.expect_gets(&[]);
}

#[test]
fn projection_cache_and_missing_original_are_checked_before_recovery() {
    let mut store = Store::reopened(0);
    let index = store.batch_index(8);
    let read = |store: &mut Store| store.batch(&index, &grants(8), &[A, B], request(8), BATCH);
    // The single-series fixture puts one verified local file in its projection.
    assert!(read(&mut store).is_err());
    store.local = tempdir().unwrap();
    let last = store.source(7);
    let saved = last.with_extension("saved");
    fs::rename(&last, &saved).unwrap();
    assert!(read(&mut store).is_err());
    fs::rename(saved, last).unwrap();
    for stats in [false, true] {
        let objects = Observed {
            dir: DirectoryObjects::open(store.objects.path()).unwrap(),
            calls: store.calls.clone(),
            pool: Arc::downgrade(&store.pool),
        };
        store.tier = if stats {
            ColdTier::start_with_cache_stats(objects, LIMITS.window.max_part_bytes, 1)
        } else {
            ColdTier::start(objects, LIMITS.window.max_part_bytes, 0)
        }
        .unwrap();
        assert!(read(&mut store).is_err());
    }
    store.expect_gets(&[]);
}

#[test]
fn even_an_empty_batch_window_needs_complete_coverage() {
    let root = tempdir().unwrap();
    let local = tempdir().unwrap();
    let objects = tempdir().unwrap();
    let group = ScopeGroupId::SHARED;
    let slots = SlotRange::new(0, 127).unwrap();
    let req = request(2);
    let coverage = CoverageManifest::new_enrolling_with_backfill(
        group,
        TABLET,
        slots,
        EPOCH,
        TabletSeq::FIRST,
        Some(req.range),
        NodeId(1),
    )
    .unwrap();
    let mut pool = open(root.path());
    pool.register_tablet(TabletRegistration::backfilling_secondary(
        group,
        TABLET,
        slots,
        EPOCH,
        TabletSeq::FIRST,
        BTreeMap::new(),
        coverage,
    ))
    .unwrap();
    seal(&mut pool, TENANT, &[A, B], &[(A, 9), (B, 9)], &[]);
    let scope = ColdL1Scope {
        tablet_id: TABLET,
        scope_id: TENANT,
        watermark: req.watermark,
    };
    let index = pool.build_cold_window_index(scope, LIMITS.index).unwrap();
    let pool = Arc::new(Mutex::new(pool));
    let calls = Arc::new(Mutex::new(Calls::default()));
    let backend = Observed {
        dir: DirectoryObjects::open(objects.path()).unwrap(),
        pool: Arc::downgrade(&pool),
        calls: calls.clone(),
    };
    let mut tier =
        ColdTier::start_with_cache_stats(backend, LIMITS.window.max_part_bytes, 0).unwrap();
    let source = ReceiptSource {
        local_root: local.path(),
        tier: &mut tier,
    };
    assert!(matches!(
        index.query_batch_with_receipts(&pool, &grants(2), &[A, B], req, source, BATCH),
        Err(ColdWindowError::Index(ColdIndexError::Storage(
            ContractError::CoverageGap(_)
        )))
    ));
    assert!(calls.lock().gets.is_empty());
}

#[test]
fn a_wrong_exemplar_object_or_lost_readback_never_yields_a_prefix_or_a_repair() {
    let mut store = restarted();
    let index = store.batch_index(8);
    let trace = store.object(6);
    let bytes = fs::read(&trace).unwrap();
    let mut wrong = bytes.clone();
    wrong[0] ^= 1;
    fs::write(&trace, &wrong).unwrap();
    assert!(matches!(
        store.batch(&index, &grants(8), &[A, B], request(8), BATCH),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::CorruptFormat(_)
        )))
    ));
    store.expect_gets(&[2, 3, 4, 5, 6]);
    assert_eq!(fs::read(&trace).unwrap(), wrong);
    fs::write(&trace, &bytes).unwrap();
    store.during(UNION.len(), move |_| {
        fs::rename(&trace, trace.with_extension("offline")).unwrap();
    });
    assert!(matches!(
        store.batch(&index, &grants(8), &[A, B], request(8), BATCH),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::StorageIo(_)
        )))
    ));
    store.expect_gets(&[2, 3, 4, 5, 6, 7, 2, 3, 4, 5, 6]);
    assert!(!store.object(6).exists());
    assert_eq!(fs::read(store.source(6)).unwrap(), bytes);
}

#[test]
fn both_scheduler_snapshots_check_the_original_generation_inside_the_lock() {
    struct Reopening<'a> {
        pool: &'a Mutex<Pool>,
        before_reopen: Cell<usize>,
    }

    impl SharedPoolLock<RealFs, SimClock> for Reopening<'_> {
        type Guard<'g>
            = MutexGuard<'g, Pool>
        where
            Self: 'g;

        fn lock_exclusive(&self) -> Self::Guard<'_> {
            self.pool.lock()
        }

        fn try_lock_exclusive(&self) -> Option<Self::Guard<'_>> {
            let mut guard = self.pool.try_lock()?;
            let left = self.before_reopen.get() - 1;
            self.before_reopen.set(left);
            if left == 0 {
                reopen_in_place(&mut guard);
            }
            Some(guard)
        }
    }

    let mut store = restarted();
    // Swap at every actual scheduler acquisition, including both halves of
    // the last part. The path, manifest, part numbers and contents all match.
    for attempt in 1..=2 * UNION.len() {
        let index = store.batch_index(8);
        let (manifest, generation) = store.batch_generation();
        let pool = Reopening {
            pool: &store.pool,
            before_reopen: Cell::new(attempt),
        };
        let source = ReceiptSource {
            local_root: store.local.path(),
            tier: &mut store.tier,
        };
        let result =
            index.query_batch_with_receipts(&pool, &grants(8), &[A, B], request(8), source, BATCH);
        assert_eq!(pool.before_reopen.get(), 0);
        assert_eq!(
            result.unwrap_err(),
            ColdWindowError::Index(ColdIndexError::StaleIndex)
        );
        let (current, reset) = store.batch_generation();
        assert_eq!(current, manifest);
        assert_ne!(reset, generation);
        assert_eq!(store.pool.lock().l1_parts(TABLET).unwrap(), store.catalog);
        store.expect_gets(&UNION[..attempt / 2]);
    }
    let index = store.batch_index(8);
    store.during(2 * UNION.len(), reopen_in_place);
    assert_eq!(
        store.batch(&index, &grants(8), &[A, B], request(8), BATCH),
        Err(ColdWindowError::Index(ColdIndexError::StaleIndex))
    );
    store.expect_gets(&UNION.repeat(2));
}

#[test]
fn changes_during_recovery_or_the_last_reader_get_discard_the_batch() {
    let mut store = restarted();
    let index = store.batch_index(8);
    store.during(1, |pool| seal(pool, TENANT, &[], &[], &[(A, 0, "new")]));
    assert!(store
        .batch(&index, &grants(8), &[A, B], request(8), BATCH)
        .is_err());
    store.expect_gets(&[2]);

    let mut store = restarted();
    let index = store.batch_index(8);
    let first = store.source(2);
    store.during(12, move |_| {
        let old = first.with_extension("old");
        fs::rename(&first, &old).unwrap();
        fs::copy(old, first).unwrap();
    });
    assert!(store
        .batch(&index, &grants(8), &[A, B], request(8), BATCH)
        .is_err());
    store.expect_gets(&UNION.repeat(2));
    let projection = store.local.path().join("unexpected");
    store.during(12, move |_| fs::write(projection, b"late").unwrap());
    assert!(store
        .batch(&index, &grants(8), &[A, B], request(8), BATCH)
        .is_err());
    store.expect_gets(&UNION.repeat(2));
    store.local = tempdir().unwrap();
    store.during(12, |pool| {
        pool.fence_tablet(TABLET, Epoch(2)).unwrap();
    });
    assert!(store
        .batch(&index, &grants(8), &[A, B], request(8), BATCH)
        .is_err());
    store.expect_gets(&UNION.repeat(2));
}

// Commit one more definition in the same tenant without sealing a new part.
fn append_later(pool: &mut Pool) {
    let seq = pool
        .tablet_fence_state(TABLET)
        .unwrap()
        .durable_seq
        .checked_next()
        .unwrap();
    let origin = OriginSeq::new(EPOCH, seq, 0);
    let name = CanonicalLabel::new("__name__", "receipt_4").unwrap();
    let frame = TabletReplicateFrame {
        tablet_id: TABLET,
        epoch: EPOCH,
        tablet_seq: seq,
        scope_id: TENANT,
        sub_batch_id: SubBatchId(seq.0.into()),
        payload_sha256: [seq.0 as u8; 32],
        inline_series_defs: vec![SeriesDef::new(TENANT, LATER, vec![name], origin).unwrap()],
        samples: vec![TimedSample {
            series_id: LATER,
            timestamp_ms: 0,
            start_timestamp_ms: 0,
            value: SampleValue::Float(10.0),
            origin,
        }],
        exemplars: vec![],
        piggybacked_committed_seq: seq,
    };
    let ack = pool.apply_node_replicate_batch(NodeReplicateBatch {
        frames: vec![frame],
    });
    assert!(matches!(ack.results.as_slice(), [Ok(_)]), "{ack:?}");
}

#[test]
fn same_tenant_append_keeps_the_old_cut_and_does_not_grant_an_extra_id() {
    let mut store = restarted();
    let generation = store.batch_generation();
    let before = store.compare_batch(&[B, A], request(8), UNION, BATCH);
    store.during(4, append_later);
    // As in query_batch, a newer committed cut with complete coverage of
    // this one must neither broaden nor invalidate an exact-ID L1 read.
    assert_eq!(
        store.compare_batch(&[B, A], request(8), UNION, BATCH),
        before
    );
    assert_eq!(store.batch_generation(), generation);
    assert_eq!(
        store
            .pool
            .lock()
            .tablet_coverage(TABLET)
            .unwrap()
            .committed_seq,
        TabletSeq(10)
    );

    let ids = &[B, A, LATER];
    let mut policy = grants(8);
    policy.insert(LATER, request(8));
    let old = store.batch_index(8);
    assert!(matches!(
        store.batch(&old, &policy, ids, request(8), BATCH),
        Err(ColdWindowError::Index(ColdIndexError::Storage(
            ContractError::UnknownSeriesId {
                series_id: LATER,
                ..
            }
        )))
    ));
    let current = store.batch_index(10);
    assert!(matches!(
        store.batch(&current, &grants(10), ids, request(10), BATCH),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::InvalidArgument("cold batch outside series grant")
        )))
    ));
    store.expect_gets(&[]);
}

#[test]
fn recovery_checks_manifest_and_role_even_when_l1_is_unchanged() {
    let mut store = restarted();
    append_later(&mut store.pool.lock());
    let index = store.batch_index(8);
    let manifest = store.pool.lock().manifest_seq();
    store.during(3, |pool| {
        assert_eq!(pool.sim_step_checkpoint_l0().unwrap().len(), 1);
    });
    assert_eq!(
        store.batch(&index, &grants(8), &[A, B], request(8), BATCH),
        Err(ColdWindowError::Index(ColdIndexError::StaleIndex))
    );
    store.expect_gets(&UNION[..3]);
    assert_ne!(store.pool.lock().manifest_seq(), manifest);
    assert_eq!(store.pool.lock().l1_parts(TABLET).unwrap(), store.catalog);

    let index = store.batch_index(8);
    store.during(UNION.len(), |pool| {
        pool.fence_tablet(TABLET, Epoch(2)).unwrap();
    });
    assert!(matches!(
        store.batch(&index, &grants(8), &[A, B], request(8), BATCH),
        Err(ColdWindowError::Index(ColdIndexError::Storage(
            ContractError::RoleMismatch { .. }
        )))
    ));
    store.expect_gets(UNION);
}
