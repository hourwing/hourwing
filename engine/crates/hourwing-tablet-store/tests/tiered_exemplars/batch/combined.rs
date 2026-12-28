// SPDX-License-Identifier: Apache-2.0
//! Compare the two columns independently with ordinary committed readers.

use super::*;
use hourwing_tablet_contract::CommittedReadView;
use hourwing_tablet_store::store_pool::cold_index::window::batch::ColdBatchSeries;

const SAMPLE_ONLY: SeriesId = SeriesId(3);
const EXEMPLAR_ONLY: SeriesId = SeriesId(4);
const EMPTY: SeriesId = SeriesId(5);
const IDS: [SeriesId; 5] = [EMPTY, ALIAS, SAMPLE_ONLY, A, EXEMPLAR_ONLY];
const COMBINED: ColdBatchLimits = ColdBatchLimits {
    max_series: MAX_BATCH_SERIES,
    query: ColdQueryBudget {
        max_examined_parts: 128,
        max_index_blocks: 64,
        max_candidates: 64,
    },
    window: WindowLimits {
        max_series_quota: 3,
        ..LIMITS
    },
};

fn sample_policy(request: L1Window) -> BTreeMap<SeriesId, L1Window> {
    BTreeMap::from(IDS.map(|id| (id, request)))
}

fn exemplar_policy(cut: u64) -> BTreeMap<SeriesId, L1Window> {
    let mut grants = policy(cut);
    for id in [SAMPLE_ONLY, EXEMPLAR_ONLY, EMPTY] {
        grants.insert(id, window(cut, 10, 60));
    }
    grants
}

fn sample(series_id: SeriesId, seq: u64, timestamp_ms: i64) -> TimedSample {
    TimedSample {
        series_id,
        timestamp_ms,
        start_timestamp_ms: timestamp_ms - seq as i64,
        value: SampleValue::Float(seq as f64),
        origin: OriginSeq::new(EPOCH, TabletSeq(seq), 0),
    }
}

// The backfill is exemplar-only. The second archive and the next checkpoint
// each contain both kinds of rows. The final WAL frame is durable but pending.
fn mixed_store() -> Store {
    let root = tempdir().unwrap();
    let mut pool = enroll(&root, CoverageManifest::ALL_TIME);
    install_history(&mut pool);
    append(
        &mut pool,
        SCOPE,
        3,
        3,
        Some(ALIAS),
        vec![sample(A, 3, 10), sample(A, 3, 30), sample(ALIAS, 3, 30)],
        vec![trace(A, 3, 30, "dup"), trace(ALIAS, 3, 30, "dup")],
    );
    let first = pool.sim_step_checkpoint_l0().unwrap();
    let parts = pool.sim_step_compact_l0_to_l1(first[0].part_id).unwrap();
    assert_eq!(parts.len(), 1);
    append(
        &mut pool,
        SCOPE,
        4,
        4,
        Some(SAMPLE_ONLY),
        vec![
            sample(A, 4, 30),
            sample(A, 4, 40),
            sample(SAMPLE_ONLY, 4, 30),
        ],
        vec![
            trace(A, 4, 30, "dup"),
            trace(A, 4, 40, "edge"),
            trace(ALIAS, 4, 30, "l0"),
        ],
    );
    append(
        &mut pool,
        SCOPE,
        5,
        5,
        Some(EXEMPLAR_ONLY),
        vec![],
        vec![trace(EXEMPLAR_ONLY, 5, 30, "dup")],
    );
    assert_eq!(pool.sim_step_checkpoint_l0().unwrap().len(), 1);
    append(
        &mut pool,
        SCOPE,
        6,
        6,
        Some(EMPTY),
        vec![
            sample(A, 6, 30),
            TimedSample {
                start_timestamp_ms: 29,
                value: SampleValue::Float(-0.0),
                origin: OriginSeq::new(EPOCH, TabletSeq(6), 1),
                ..sample(A, 6, 30)
            },
            sample(A, 6, 50),
            sample(EMPTY, 6, 90),
        ],
        vec![
            trace(A, 6, 30, "dup"),
            trace(A, 6, 30, "stage"),
            trace(A, 6, 40, "edge"),
            trace(ALIAS, 6, 50, "right"),
        ],
    );
    append(
        &mut pool,
        SCOPE,
        7,
        6,
        None,
        vec![sample(A, 7, 30), sample(EMPTY, 7, 60)],
        vec![trace(A, 7, 30, "pending"), trace(EMPTY, 7, 60, "pending")],
    );
    verified(Store::archive(root, pool))
}

fn compare(store: &Store, request: L1Window, ids: &[SeriesId], series: &[ColdBatchSeries]) {
    let ordinary = store
        .pool
        .lock()
        .open_read_view(TABLET, SCOPE, request.watermark)
        .unwrap();
    assert_eq!(ordinary.watermark(), request.watermark);
    assert_eq!(series.len(), ids.len());
    for (item, &id) in series.iter().zip(ids) {
        assert_eq!(item.series_id, id);
        let samples = ordinary.query_series_samples(id, request.range).unwrap();
        assert_eq!(item.samples, samples);
        for (row, expected) in item.samples.iter().zip(samples) {
            assert_eq!(row.start_timestamp_ms, expected.start_timestamp_ms);
            assert_eq!(row.origin, expected.origin);
            if let (SampleValue::Float(a), SampleValue::Float(b)) = (&row.value, &expected.value) {
                assert_eq!(a.to_bits(), b.to_bits());
            }
        }
        let points = ordinary.query_series_exemplars(id, request.range).unwrap();
        assert_eq!(item.exemplars, points);
        for (row, expected) in item.exemplars.iter().zip(points) {
            assert!(row.same_point(&expected));
            assert_eq!(row.origin, expected.origin);
        }
    }
}

#[test]
fn both_columns_match_their_own_origins_at_each_cut_with_one_get_per_part() {
    let store = mixed_store();
    let receipts: Vec<_> = store.receipts.values().cloned().collect();
    let bytes: usize = receipts.iter().map(ArchivedPart::bytes).sum();
    assert_eq!(receipts.len(), 2);
    for cut in 3..=6 {
        let index = store.index(cut);
        let ids = if cut == 6 { &IDS[..] } else { &[ALIAS, A][..] };
        for (lo, hi) in [(10, 60), (30, 30), (40, 40), (50, 50), (60, 60)] {
            let request = window(cut, lo, hi);
            let before = store.tier.cache_stats().unwrap();
            let result = index
                .query_tiered_batch_combined(
                    &store.pool,
                    &sample_policy(request),
                    &exemplar_policy(cut),
                    ids,
                    request,
                    store.source(),
                    COMBINED,
                )
                .unwrap();
            assert_eq!(result.watermark, request.watermark);
            compare(&store, request, ids, &result.series);
            let after = store.tier.cache_stats().unwrap();
            let count = if lo <= 30 { 2 } else { 0 };
            assert_eq!(result.candidates, count * ids.len());
            assert_eq!(result.l1.touched_parts, count);
            assert_eq!(result.l1.archive_bindings, count);
            assert_eq!(result.l1.archived_parts, count);
            assert_eq!(result.l1.local_parts, 0);
            assert_eq!(store.gets(), receipts[..count]);
            assert_eq!(after.object_gets - before.object_gets, count as u64);
            assert_eq!(result.l1.backfill_bytes, if count == 0 { 0 } else { bytes });
            assert_eq!(
                after.fetched_bytes - before.fetched_bytes,
                result.l1.backfill_bytes as u64
            );
            assert_eq!(store.tier.cached_bytes(), 0);
            if lo == 60 {
                assert!(result
                    .series
                    .iter()
                    .all(|s| s.samples.is_empty() && s.exemplars.is_empty()));
            }
            if cut != 6 || lo != 10 {
                continue;
            }
            assert_eq!((result.staging_samples, result.l0_samples), (3, 3));
            assert_eq!((result.staging_exemplars, result.l0_exemplars), (4, 4));
            assert_eq!((result.l0_sample_parts, result.l0_exemplar_parts), (1, 1));
            assert!(result.l0_sample_pages > 0);
            let rows = result.series;
            assert!(rows[0].samples.is_empty() && rows[0].exemplars.is_empty());
            assert_eq!(rows[2].samples, [sample(SAMPLE_ONLY, 4, 30)]);
            assert!(rows[2].exemplars.is_empty());
            assert!(rows[4].samples.is_empty());
            assert_eq!(rows[4].exemplars, [trace(EXEMPLAR_ONLY, 5, 30, "dup")]);
            let a = &rows[3];
            assert_eq!(a.samples.len(), 4);
            assert_eq!(a.samples[0], sample(A, 3, 10));
            assert_eq!(a.samples[1].origin, OriginSeq::new(EPOCH, TabletSeq(6), 1));
            assert_eq!(a.samples[1].start_timestamp_ms, 29);
            assert!(matches!(
                &a.samples[1].value,
                SampleValue::Float(value) if value.to_bits() == (-0.0_f64).to_bits()
            ));
            assert_eq!(a.samples[2], sample(A, 4, 40));
            assert!(a.exemplars.contains(&trace(A, 1, 30, "dup")));
            assert_eq!(
                a.exemplars.iter().filter(|e| e.timestamp_ms == 30).count(),
                2
            );
            assert_eq!(
                a.exemplars.last().unwrap().origin,
                OriginSeq::new(EPOCH, TabletSeq(4), 1)
            );
        }
    }
}

#[test]
fn an_ungranted_sample_only_archive_is_never_fetched() {
    let store = with_exclusive_parts();
    let request = window(11, 10, 60);
    let receipts: Vec<_> = store.receipts.values().cloned().collect();
    assert_eq!(receipts.len(), 5);
    let mut limits = COMBINED;
    limits.window.max_backfill_bytes = receipts[..4].iter().map(ArchivedPart::bytes).sum();
    let batch = store
        .index(11)
        .query_tiered_batch_combined(
            &store.pool,
            &BTreeMap::from([(A, request), (ALIAS, request)]),
            &policy(11),
            &[ALIAS, A],
            request,
            store.source(),
            limits,
        )
        .unwrap();
    compare(&store, request, &[ALIAS, A], &batch.series);
    assert_eq!(batch.candidates, 6);
    assert_eq!(batch.l1.backfill_bytes, limits.window.max_backfill_bytes);
    assert_eq!(store.gets(), receipts[..4]);
}

#[test]
fn neither_grant_can_substitute_for_the_other_even_on_a_miss() {
    let store = mixed_store();
    let pool = ChangingPool {
        initial: &store.pool,
        replacement: &store.pool,
        change_at: usize::MAX,
        calls: Cell::new(0),
    };
    let request = window(6, 60, 60);
    let index = store.index(6);
    let samples = sample_policy(request);
    let points = exemplar_policy(6);
    let denied = |s: &BTreeMap<_, _>, e: &BTreeMap<_, _>, ids: &[SeriesId], max_series| {
        let result = index.query_tiered_batch_combined(
            &pool,
            s,
            e,
            ids,
            request,
            store.source(),
            ColdBatchLimits {
                max_series,
                ..COMBINED
            },
        );
        assert!(matches!(
            result,
            Err(ColdWindowError::Read(WindowQueryError::Contract(
                ContractError::InvalidArgument(_)
            )))
        ));
        assert_eq!(pool.calls.get(), 0);
    };
    denied(&samples, &samples, &IDS, 5);
    denied(&samples, &points, &[], 5);
    denied(&samples, &points, &[A, A], 5);
    denied(&samples, &points, &IDS, 4);
    let many: Vec<_> = (1..=17).map(SeriesId).collect();
    let grants: BTreeMap<_, _> = many.iter().map(|&id| (id, request)).collect();
    denied(&grants, &grants.clone(), &many, usize::MAX);
    let mut bad = samples.clone();
    bad.remove(&EMPTY);
    denied(&bad, &points, &IDS, 5);
    denied(&samples, &bad, &IDS, 5);
    for wrong in [
        window(5, 60, 60),
        window(7, 60, 60),
        window(6, 10, 59),
        window(6, 61, 90),
        L1Window {
            tablet_id: TabletId(2),
            ..request
        },
        L1Window {
            scope_id: OTHER,
            ..request
        },
        L1Window {
            watermark: ReadWatermark::new(Epoch(1), TabletSeq(6)),
            ..request
        },
    ] {
        bad.insert(EMPTY, wrong);
        denied(&bad, &points, &IDS, 5);
        denied(&samples, &bad, &IDS, 5);
    }
    bad.insert(EMPTY, window(6, 59, 60));
    denied(&bad, &points, &IDS, 5);
    assert!(store.gets().is_empty());
}

#[test]
fn definitions_commits_and_the_live_catalog_must_match_the_exact_window() {
    let store = mixed_store();
    let read = |index: &ColdWindowIndex, cut| {
        let request = window(cut, 10, 60);
        index.query_tiered_batch_combined(
            &store.pool,
            &sample_policy(request),
            &exemplar_policy(cut),
            &IDS,
            request,
            store.source(),
            COMBINED,
        )
    };
    let old = store.index(5);
    assert!(matches!(
        read(&old, 5),
        Err(ColdWindowError::Index(ColdIndexError::Storage(
            ContractError::UnknownSeriesId {
                series_id: EMPTY,
                ..
            }
        )))
    ));
    let current = store.index(6);
    assert!(matches!(
        read(&current, 7),
        Err(ColdWindowError::Index(ColdIndexError::Storage(
            ContractError::ReadWatermarkNotReached { .. }
        )))
    ));
    let stale = ColdWindowError::Index(ColdIndexError::StaleIndex);
    assert_eq!(read(&old, 6).unwrap_err(), stale);
    assert_eq!(read(&mixed_store().index(6), 6).unwrap_err(), stale);
    let part = store.pool.lock().l0_part_ids(TABLET).unwrap()[0];
    store.pool.lock().sim_step_compact_l0_to_l1(part).unwrap();
    assert_eq!(read(&current, 6).unwrap_err(), stale);
    assert!(store.gets().is_empty());
}

#[test]
fn staging_alone_needs_complete_coverage_and_no_archive_budget() {
    let root = tempdir().unwrap();
    let mut pool = enroll(&root, TimeRange::inclusive(20, 30).unwrap());
    for (seq, id) in [(3, A), (4, ALIAS)] {
        append(
            &mut pool,
            SCOPE,
            seq,
            seq,
            Some(id),
            vec![sample(id, seq, 40)],
            vec![trace(id, seq, 40, "ready")],
        );
    }
    let store = verified(Store::archive(root, pool));
    let index = store.index(4);
    let mut limits = COMBINED;
    limits.window.max_parts = 0;
    limits.window.max_backfill_bytes = 0;
    limits.query.max_candidates = 0;
    limits.query.max_examined_parts = 0;
    limits.query.max_index_blocks = 0;
    let read = |request| {
        index.query_tiered_batch_combined(
            &store.pool,
            &sample_policy(request),
            &policy(4),
            &[A, ALIAS],
            request,
            store.source(),
            limits,
        )
    };
    assert!(matches!(
        read(window(4, 10, 60)),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::CoverageGap(_)
        )))
    ));
    let request = window(4, 31, 60);
    let result = read(request).unwrap();
    assert_eq!((result.staging_samples, result.staging_exemplars), (2, 2));
    assert_eq!(result.candidates, 0);
    compare(&store, request, &[A, ALIAS], &result.series);
    assert!(store.gets().is_empty());
}

#[test]
fn exactly_one_pin_then_one_planning_guard_then_one_delivery_check() {
    let store = mixed_store();
    let other = mixed_store();
    let index = store.index(6);
    let request = window(6, 10, 60);
    for change_at in [2, 3, 4] {
        let pool = ChangingPool {
            initial: &store.pool,
            replacement: &other.pool,
            change_at,
            calls: Cell::new(0),
        };
        let result = index.query_tiered_batch_combined(
            &pool,
            &sample_policy(request),
            &exemplar_policy(6),
            &IDS,
            request,
            store.source(),
            COMBINED,
        );
        if change_at < 4 {
            assert_eq!(
                result.unwrap_err(),
                ColdWindowError::Index(ColdIndexError::StaleIndex)
            );
        } else {
            compare(&store, request, &IDS, &result.unwrap().series);
        }
        assert_eq!(pool.calls.get(), change_at.min(3));
        assert_eq!(store.gets().len(), if change_at == 2 { 0 } else { 2 });
    }
}

#[test]
fn unlocked_get_cannot_publish_rows_across_a_write_or_replacement() {
    for action in [
        DuringGet::Write,
        DuringGet::Checkpoint,
        DuringGet::Compact,
        DuringGet::Fence,
    ] {
        let store = mixed_store();
        let request = window(6, 10, 60);
        let index = store.index(6);
        store.observed.lock().action = Some(action);
        let read = index.query_tiered_batch_combined(
            &store.pool,
            &sample_policy(request),
            &exemplar_policy(6),
            &IDS,
            request,
            store.source(),
            COMBINED,
        );
        assert_eq!(
            read.unwrap_err(),
            ColdWindowError::Index(ColdIndexError::StaleIndex)
        );
        assert_eq!(store.gets().len(), 2);
    }
}

#[test]
fn one_budget_pays_for_both_hot_columns_and_the_unique_cold_union() {
    let store = mixed_store();
    let request = window(6, 10, 60);
    let index = store.index(6);
    let read = |limits| {
        index.query_tiered_batch_combined(
            &store.pool,
            &sample_policy(request),
            &exemplar_policy(6),
            &IDS,
            request,
            store.source(),
            limits,
        )
    };
    let l0 = store.pool.lock().l0_parts(TABLET).unwrap();
    let section = l0[0].section_for_scope(SCOPE).unwrap();
    let l1 = store.pool.lock().l1_parts(TABLET).unwrap();
    let shared = &l1[1];
    let hot_bounds = &section.series_time_bounds;
    let hot_blocks =
        hot_bounds.block_count() + usize::from(!section.series_bitmap.shares_index(hot_bounds));
    let bounds = &shared.series_time_bounds;
    let cold_blocks =
        bounds.block_count() + usize::from(!shared.series_bitmap.shares_index(bounds));
    let labels = |values: &[&str]| {
        values
            .iter()
            .map(|v| size_of::<CanonicalLabel>() + "trace_id".len() + v.len())
            .sum::<usize>()
    };
    let label_bound =
        MAX_EXEMPLAR_LABEL_RUNES / 2 * size_of::<CanonicalLabel>() + 4 * MAX_EXEMPLAR_LABEL_RUNES;
    // Six staged sample slots (including pending), three L0, three L1.
    // Exemplar sort and output need four visible staged, four L0, five L1.
    let sample_slots =
        12 * (size_of::<((SeriesId, i64), TimedSample)>() + 2 * size_of::<TimedSample>());
    let point_slots = 2 * 13 * size_of::<TimedExemplar>()
        + 4 * label_bound
        + labels(&["dup", "stage", "edge", "right"])
        + 5 * size_of::<TimedExemplar>()
        + labels(&["left", "older", "dup", "dup", "dup"]);
    let exact = ColdBatchLimits {
        max_series: IDS.len(),
        query: ColdQueryBudget {
            // Sample pin (6), exemplar pin and recheck (9), L0 exemplar
            // read and L1 probe bound (2), then three headers per ID.
            max_examined_parts: 17 + 3 * IDS.len(),
            max_candidates: 3 + 2 * IDS.len(),
            // Both L0 decoders, one sample quota witness and the L1 probes.
            max_index_blocks: 2 * hot_blocks + bounds.block_count() + IDS.len() * cold_blocks,
        },
        window: WindowLimits {
            max_parts: 4, // both L0 reads, both archives
            max_selected_rows: 6 + 6 + 3 + 4 + 3 + 5,
            max_backfill_bytes: store.receipts.values().map(ArchivedPart::bytes).sum(),
            max_payload_bytes: IDS.len() * size_of::<ColdBatchSeries>()
                + sample_slots
                + point_slots,
            max_series_quota: 3, // A is shared, ALIAS is cold, SAMPLE_ONLY is hot
            ..LIMITS
        },
    };
    let batch = read(exact).unwrap();
    compare(&store, request, &IDS, &batch.series);
    assert_eq!(store.gets().len(), 2);
    for query in [
        ColdQueryBudget {
            max_examined_parts: exact.query.max_examined_parts - 1,
            ..exact.query
        },
        ColdQueryBudget {
            max_candidates: exact.query.max_candidates - 1,
            ..exact.query
        },
        ColdQueryBudget {
            max_index_blocks: exact.query.max_index_blocks - 1,
            ..exact.query
        },
    ] {
        assert_eq!(
            read(ColdBatchLimits { query, ..exact }).unwrap_err(),
            ColdWindowError::Index(ColdIndexError::QueryBudget)
        );
    }
    for window in [
        WindowLimits {
            max_parts: exact.window.max_parts - 1,
            ..exact.window
        },
        WindowLimits {
            max_selected_rows: exact.window.max_selected_rows - 1,
            ..exact.window
        },
        WindowLimits {
            max_backfill_bytes: exact.window.max_backfill_bytes - 1,
            ..exact.window
        },
        WindowLimits {
            max_part_bytes: 1,
            ..exact.window
        },
    ] {
        assert!(
            read(ColdBatchLimits { window, ..exact }).is_err(),
            "{window:?}"
        );
    }
    assert!(store.gets().is_empty());
    let mut short = exact;
    short.window.max_payload_bytes -= 1;
    assert!(matches!(
        read(short),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::InvalidArgument(_)
        )))
    ));
    assert_eq!(store.gets().len(), 2);
    let mut short = exact;
    short.window.max_series_quota -= 1;
    assert!(matches!(
        read(short),
        Err(ColdWindowError::Read(
            WindowQueryError::SeriesQuotaExceeded { .. }
        ))
    ));
    assert_eq!(store.gets().len(), 2);
}

#[test]
fn bad_binding_or_second_object_discards_every_column_and_id() {
    let store = mixed_store();
    let request = window(6, 10, 60);
    let index = store.index(6);
    let read = |source: ColdWindowSource<'_, Objects>| {
        index.query_tiered_batch_combined(
            &store.pool,
            &sample_policy(request),
            &exemplar_policy(6),
            &IDS,
            request,
            source,
            COMBINED,
        )
    };
    let cached = measured_tier(&store, 1 << 20);
    assert!(read(ColdWindowSource {
        tier: &cached,
        ..store.source()
    })
    .is_err());
    let mut receipts = store.receipts.clone();
    let (last_id, last) = receipts.pop_last().unwrap();
    assert!(read(ColdWindowSource {
        receipts: &receipts,
        ..store.source()
    })
    .is_err());
    receipts.insert(last_id, store.receipts.values().next().unwrap().clone());
    assert!(read(ColdWindowSource {
        receipts: &receipts,
        ..store.source()
    })
    .is_err());
    assert!(store.gets().is_empty());

    let expected: Vec<_> = store.receipts.values().cloned().collect();
    let path = store.objects.path().join(last.object_name());
    let mut bytes = fs::read(&path).unwrap();
    bytes[0] ^= 1;
    fs::write(&path, bytes).unwrap();
    assert!(matches!(
        read(store.source()),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::CorruptFormat(_)
        )))
    ));
    assert_eq!(store.gets(), expected);
    fs::remove_file(path).unwrap();
    assert!(matches!(
        read(store.source()),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::StorageIo(_)
        )))
    ));
    assert_eq!(store.gets(), expected);
    assert!(!store.pool.lock().is_poisoned());
}

#[test]
fn neither_hot_decoder_can_be_bypassed_by_a_warm_ordinary_read() {
    let store = mixed_store();
    let request = window(6, 10, 60);
    let index = store.index(6);
    let read = || {
        index.query_tiered_batch_combined(
            &store.pool,
            &sample_policy(request),
            &exemplar_policy(6),
            &IDS,
            request,
            store.source(),
            COMBINED,
        )
    };
    compare(&store, request, &IDS, &read().unwrap().series);
    assert_eq!(store.gets().len(), 2);
    let part = store.pool.lock().l0_parts(TABLET).unwrap().pop().unwrap();
    let path = store.root.path().join(l0_part_filename(part.part_id));
    let section = part.section_for_scope(SCOPE).unwrap();
    let original = fs::read(&path).unwrap();
    for offset in [section.page_offset, section.exemplar_offset] {
        let mut damaged = original.clone();
        damaged[offset as usize] ^= 1;
        fs::write(&path, damaged).unwrap();
        assert!(read().is_err());
    }
    fs::remove_file(path).unwrap();
    assert!(read().is_err());
    assert!(store.gets().is_empty());
}

struct ReplaceProjection {
    backend: Objects,
    live: std::path::PathBuf,
    retired: std::path::PathBuf,
}

impl PartObjects for ReplaceProjection {
    fn put_if_absent(&self, _: &ArchivedPart, _: &[u8]) -> io::Result<()> {
        panic!("unexpected write during read")
    }

    fn get(&self, part: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        self.backend.get(part, dst)?;
        if self.backend.observed.lock().gets.len() == 1 {
            fs::rename(&self.live, &self.retired)?;
            fs::create_dir(&self.live)?;
        }
        Ok(())
    }
}

#[test]
fn replacing_the_projection_with_another_empty_directory_is_stale() {
    let store = mixed_store();
    let retired = tempdir().unwrap();
    let tier = ColdTier::start_with_cache_stats(
        ReplaceProjection {
            backend: Objects {
                directory: DirectoryObjects::open(store.objects.path()).unwrap(),
                observed: store.observed.clone(),
                pool: Arc::downgrade(&store.pool),
            },
            live: store.projection.path().to_owned(),
            retired: retired.path().join("original"),
        },
        LIMITS.max_part_bytes,
        0,
    )
    .unwrap();
    let request = window(6, 10, 60);
    let result = store.index(6).query_tiered_batch_combined(
        &store.pool,
        &sample_policy(request),
        &exemplar_policy(6),
        &IDS,
        request,
        ColdWindowSource {
            local_root: store.projection.path(),
            tier: &tier,
            receipts: &store.receipts,
        },
        COMBINED,
    );
    assert_eq!(
        result.unwrap_err(),
        ColdWindowError::Index(ColdIndexError::StaleIndex)
    );
    assert_eq!(store.gets().len(), 2);
}
