// SPDX-License-Identifier: Apache-2.0

#[path = "batch/combined.rs"]
mod combined;

use super::*;
use hourwing_tablet_store::store_pool::cold_index::window::batch::{
    ColdBatchLimits, MAX_BATCH_SERIES,
};
use hourwing_tablet_store::SharedPoolLock;
use std::cell::Cell;

const BATCH: ColdBatchLimits = ColdBatchLimits {
    max_series: MAX_BATCH_SERIES,
    query: QUERY,
    window: LIMITS,
};

// The independent policy permits the intersection [10, 60] for both IDs.
fn policy(cut: u64) -> BTreeMap<SeriesId, L1Window> {
    BTreeMap::from([(A, window(cut, 0, 60)), (ALIAS, window(cut, 10, 90))])
}

fn measured_tier(store: &Store, cache: usize) -> ColdTier<Objects> {
    let backend = Objects {
        directory: DirectoryObjects::open(store.objects.path()).unwrap(),
        observed: store.observed.clone(),
        pool: Arc::downgrade(&store.pool),
    };
    ColdTier::start_with_cache_stats(backend, LIMITS.max_part_bytes, cache).unwrap()
}

fn verified(mut store: Store) -> Store {
    store.tier = measured_tier(&store, 0);
    store
}

fn check_rows(store: &Store, id: SeriesId, request: L1Window, rows: &[TimedExemplar]) {
    let ordinary = store.ordinary(id, request);
    assert_eq!(rows, ordinary);
    for (row, expected) in rows.iter().zip(ordinary) {
        assert!(row.same_point(&expected));
        assert_eq!(row.origin, expected.origin);
    }
}

#[test]
fn committed_order_labels_bits_and_first_origins_match_each_ordinary_id() {
    let store = verified(Store::new());
    let index = store.index(6);
    let grants = policy(6);
    let read = |request| {
        index
            .query_tiered_exemplars_batch(
                &store.pool,
                &grants,
                &[ALIAS, A],
                request,
                store.source(),
                BATCH,
            )
            .unwrap()
    };
    let request = window(6, 10, 60);
    let batch = read(request);
    assert_eq!(batch.watermark, request.watermark);
    assert_eq!(batch.series.len(), 2);
    assert_eq!((batch.l0_parts, batch.l1_candidates), (1, 4));
    assert_eq!(batch.l1.local_parts, 0);
    assert_eq!(batch.l1.touched_parts, 2);
    assert_eq!(batch.l1.archived_parts, 2);
    assert_eq!(batch.l1.archive_bindings, 2);
    assert_eq!(store.tier.cached_bytes(), 0);
    assert_eq!(
        store.gets(),
        store.receipts.values().cloned().collect::<Vec<_>>()
    );
    for (item, (id, l0, staged)) in batch.series.iter().zip([(ALIAS, 1, 1), (A, 3, 6)]) {
        assert_eq!(
            (item.series_id, item.l0_rows, item.staging_rows),
            (id, l0, staged)
        );
        check_rows(&store, id, request, &item.exemplars);
        assert!(item.exemplars.iter().all(|row| row.origin.tablet_seq <= 6));
    }
    let a = &batch.series[1].exemplars;
    assert_eq!(a.len(), 11);
    assert!(a.contains(&trace(A, 1, 30, "dup")));
    assert_eq!(
        a.iter().find(|r| r.timestamp_ms == 40).unwrap().origin,
        OriginSeq::new(EPOCH, TabletSeq(4), 2)
    );
    let same_ms = read(window(6, 30, 30));
    let points = &same_ms.series[1].exemplars;
    assert_eq!(
        points.iter().map(|r| r.value.to_bits()).collect::<Vec<_>>(),
        [-0.0_f64, 0.0, 1.0, 1.0, 1.0, 2.0].map(f64::to_bits)
    );
    assert_eq!(
        points
            .iter()
            .map(|r| r.labels[0].value.as_str())
            .collect::<Vec<_>>(),
        ["zero", "zero", "dup", "l0", "stage", "dup"]
    );
    assert_eq!(store.gets().len(), 2);
    let right = read(window(6, 50, 50));
    assert!(right.series[0].exemplars.is_empty());
    assert_eq!(right.series[1].exemplars[0].labels[0].value, "right");
    let pending = read(window(6, 60, 60));
    assert!(pending.series.iter().all(|item| item.exemplars.is_empty()));
    assert!(store.gets().is_empty());
}

// Keep the two original archives (exemplar-only A, then shared A/ALIAS).
// Seal separate sample-only parts for each ID and a third, ungranted ID.
fn with_exclusive_parts() -> Store {
    const EXTRA: SeriesId = SeriesId(4);
    let Store { root, pool, .. } = Store::new();
    let Ok(pool) = Arc::try_unwrap(pool) else {
        panic!("expected the sole pool owner");
    };
    let mut pool = pool.into_inner();
    assert_eq!(pool.sim_step_checkpoint_l0().unwrap().len(), 1);
    for (seq, id) in [(8, A), (9, ALIAS), (10, EXTRA)] {
        let mut samples = vec![TimedSample {
            series_id: id,
            timestamp_ms: 30,
            start_timestamp_ms: 0,
            value: SampleValue::Float(8.0),
            origin: OriginSeq::new(EPOCH, TabletSeq(seq), 0),
        }];
        // The longest sample window is visited last by the partition index.
        if id == EXTRA {
            samples.push(TimedSample {
                timestamp_ms: 55,
                ..samples[0].clone()
            });
        }
        append(
            &mut pool,
            SCOPE,
            seq,
            seq,
            (id == EXTRA).then_some(EXTRA),
            samples,
            vec![],
        );
        let checkpoint = pool.sim_step_checkpoint_l0().unwrap();
        assert_eq!(checkpoint.len(), 1);
        let parts = pool
            .sim_step_compact_l0_to_l1(checkpoint[0].part_id)
            .unwrap();
        assert_eq!(parts.len(), 1);
    }
    append(
        &mut pool,
        SCOPE,
        11,
        11,
        None,
        vec![],
        vec![
            trace(A, 11, 30, "dup"),
            trace(ALIAS, 11, 30, "dup"),
            trace(ALIAS, 11, 30, "链路/Span-Aa"),
            trace(EXTRA, 11, 30, "ungranted"),
        ],
    );
    verified(Store::archive(root, pool))
}

#[test]
fn one_get_per_unique_shared_exclusive_or_exemplar_only_part() {
    let store = with_exclusive_parts();
    let index = store.index(11);
    let receipts: Vec<_> = store.receipts.values().cloned().collect();
    assert_eq!(receipts.len(), 5);
    let request = window(11, 10, 60);
    let grants = policy(11);
    let limits = ColdBatchLimits {
        query: ColdQueryBudget {
            max_examined_parts: 64,
            max_candidates: 8, // two L0, two shared L1 per ID, one exclusive L1 per ID
            max_index_blocks: 64,
        },
        window: WindowLimits {
            max_parts: 7,
            max_backfill_bytes: receipts[..4].iter().map(ArchivedPart::bytes).sum(),
            ..LIMITS
        },
        ..BATCH
    };
    let read = |ids: &[SeriesId], budget| {
        index.query_tiered_exemplars_batch(
            &store.pool,
            &grants,
            ids,
            request,
            store.source(),
            budget,
        )
    };
    for (id, exclusive) in [(A, 2), (ALIAS, 3)] {
        let one = read(&[id], limits).unwrap();
        assert_eq!(one.series.len(), 1);
        assert_eq!(one.series[0].series_id, id);
        check_rows(&store, id, request, &one.series[0].exemplars);
        assert_eq!(store.gets(), [0, 1, exclusive].map(|i| receipts[i].clone()));
    }
    let batch = read(&[ALIAS, A], limits).unwrap();
    assert_eq!((batch.l0_parts, batch.l1_candidates), (2, 6));
    assert_eq!(batch.l1.archive_bindings, 4);
    assert_eq!(batch.l1.archived_parts, 4);
    assert_eq!(batch.l1.backfill_bytes, limits.window.max_backfill_bytes);
    assert_eq!(store.gets(), receipts[..4]);
    assert_eq!(batch.series.len(), 2);
    for (item, id) in batch.series.iter().zip([ALIAS, A]) {
        assert_eq!(item.series_id, id);
        check_rows(&store, id, request, &item.exemplars);
    }
    assert!(batch.series[0].exemplars.iter().any(|row| {
        row.labels[0].value == "链路/Span-Aa"
            && row.origin == OriginSeq::new(EPOCH, TabletSeq(11), 2)
    }));
    let mut short = limits;
    short.query.max_candidates -= 1;
    assert!(read(&[ALIAS, A], short).is_err());
    // The final probe rules out EXTRA. One block short, the conservative
    // extra reference cannot fit in the same candidate budget.
    let mut probes = limits;
    probes.query.max_index_blocks = batch.l1.index_blocks;
    assert_eq!(read(&[ALIAS, A], probes).unwrap(), batch);
    assert_eq!(store.gets(), receipts[..4]);
    probes.query.max_index_blocks -= 1;
    assert_eq!(
        read(&[ALIAS, A], probes).unwrap_err(),
        ColdWindowError::Index(ColdIndexError::QueryBudget)
    );
    assert!(store.gets().is_empty());
}

#[test]
fn exact_union_budgets_and_one_less_before_filtering_or_deduplication() {
    let store = verified(Store::new());
    let index = store.index(6);
    let grants = policy(6);
    let request = window(6, 10, 60);
    let read = |query, window| {
        index.query_tiered_exemplars_batch(
            &store.pool,
            &grants,
            &[A, ALIAS],
            request,
            store.source(),
            ColdBatchLimits {
                max_series: 2,
                query,
                window,
            },
        )
    };
    let query = ColdQueryBudget {
        max_examined_parts: 3 * 3 + 2 * 3, // shared scans, then three visits per ID
        max_candidates: 1 + 2 * 2,         // one L0 plus both L1 references per ID
        ..QUERY
    };
    let labels = |values: &[&str]| {
        values
            .iter()
            .map(|s| size_of::<CanonicalLabel>() + "trace_id".len() + s.len())
            .sum::<usize>()
    };
    let staged = [
        "dup",
        "stage",
        "zero",
        "zero",
        "edge",
        "right",
        "alias-staged",
    ];
    let cold = ["left", "older", "dup", "dup", "dup", "mixed", "alias-cold"];
    let l0 = 4;
    let label_bound =
        MAX_EXEMPLAR_LABEL_RUNES / 2 * size_of::<CanonicalLabel>() + 4 * MAX_EXEMPLAR_LABEL_RUNES;
    let reservation = 2 * (staged.len() + l0 + cold.len()) * size_of::<TimedExemplar>()
        + labels(&staged)
        + l0 * label_bound;
    let limits = WindowLimits {
        max_parts: 3,
        max_selected_rows: 9 + 4 + 7 + 1, // staging incl. pending, L0, L1, alias sample
        max_payload_bytes: reservation
            + cold.len() * size_of::<TimedExemplar>()
            + labels(&cold)
            + size_of::<TimedSample>(),
        max_backfill_bytes: store.receipts.values().map(ArchivedPart::bytes).sum(),
        max_series_quota: 1,
        ..LIMITS
    };
    let batch = read(query, limits).unwrap();
    assert_eq!(batch.l1.examined_parts, 6);
    assert_eq!(batch.l1.backfill_bytes, limits.max_backfill_bytes);
    for item in &batch.series {
        check_rows(&store, item.series_id, request, &item.exemplars);
    }
    assert_eq!(store.gets().len(), 2);
    for short in [
        ColdQueryBudget {
            max_examined_parts: query.max_examined_parts - 1,
            ..query
        },
        ColdQueryBudget {
            max_candidates: query.max_candidates - 1,
            ..query
        },
    ] {
        assert_eq!(
            read(short, limits).unwrap_err(),
            ColdWindowError::Index(ColdIndexError::QueryBudget)
        );
    }
    let id = store.pool.lock().l0_part_ids(TABLET).unwrap()[0];
    let l0_file = store.root.path().join(l0_part_filename(id));
    for short in [
        WindowLimits {
            max_parts: limits.max_parts - 1,
            ..limits
        },
        WindowLimits {
            max_selected_rows: limits.max_selected_rows - 1,
            ..limits
        },
        WindowLimits {
            max_backfill_bytes: limits.max_backfill_bytes - 1,
            ..limits
        },
        WindowLimits {
            max_payload_bytes: reservation - 1,
            ..limits
        },
        WindowLimits {
            max_part_bytes: fs::metadata(l0_file).unwrap().len() as usize - 1,
            ..limits
        },
    ] {
        assert!(read(query, short).is_err(), "{short:?}");
    }
    assert!(store.gets().is_empty());
    // Only decoding establishes actual visible payload and sample quota.
    let mut short = limits;
    short.max_payload_bytes -= 1;
    assert!(matches!(
        read(query, short),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::InvalidArgument(_)
        )))
    ));
    let mut no_samples = limits;
    no_samples.max_series_quota = 0;
    assert!(matches!(
        read(query, no_samples),
        Err(ColdWindowError::Read(
            WindowQueryError::SeriesQuotaExceeded { .. }
        ))
    ));
}

#[test]
fn all_grants_must_cover_the_ids_route_cut_and_full_inclusive_range_before_get() {
    let store = verified(Store::new());
    let index = store.index(6);
    let request = window(6, 10, 60);
    let read = |grants: &BTreeMap<SeriesId, L1Window>, ids: &[SeriesId], max_series| {
        index.query_tiered_exemplars_batch(
            &store.pool,
            grants,
            ids,
            request,
            store.source(),
            ColdBatchLimits {
                max_series,
                ..BATCH
            },
        )
    };
    let ids = [A, ALIAS];
    let mut grants = policy(6);
    assert!(read(&grants, &[], 2).is_err());
    assert!(read(&grants, &[A, A], 2).is_err());
    assert!(read(&grants, &ids, 1).is_err());
    grants.remove(&ALIAS);
    assert!(read(&grants, &ids, 2).is_err());
    for grant in [
        window(5, 0, 90),
        window(7, 0, 90),
        window(6, 11, 90),
        window(6, 0, 59),
        L1Window {
            scope_id: OTHER,
            ..window(6, 0, 90)
        },
        L1Window {
            tablet_id: TabletId(2),
            ..window(6, 0, 90)
        },
        L1Window {
            watermark: ReadWatermark::new(Epoch(1), TabletSeq(6)),
            ..window(6, 0, 90)
        },
    ] {
        grants.insert(ALIAS, grant);
        assert!(read(&grants, &ids, 2).is_err(), "{grant:?}");
    }
    for bad_id in [FOREIGN, SeriesId(9999)] {
        grants.insert(bad_id, window(6, 0, 90));
        assert!(matches!(
            read(&grants, &[A, bad_id], 2),
            Err(ColdWindowError::Index(ColdIndexError::Storage(
                ContractError::UnknownSeriesId { .. }
            )))
        ));
    }
    assert!(store.gets().is_empty());
}

#[test]
fn sixteen_id_cap_applies_even_without_cold_candidates() {
    let store = verified(Store::new());
    let mut grants = policy(22);
    for local in 4..=18 {
        let id = SeriesId(local);
        let seq = local + 4;
        append(
            &mut store.pool.lock(),
            SCOPE,
            seq,
            seq,
            Some(id),
            vec![],
            vec![trace(id, seq, 50, "many")],
        );
        grants.insert(id, window(22, 30, 60));
    }
    let ids: Vec<_> = grants.keys().copied().collect();
    assert_eq!(ids.len(), 17);
    let index = store.index(22);
    let read = |ids: &[SeriesId]| {
        index.query_tiered_exemplars_batch(
            &store.pool,
            &grants,
            ids,
            window(22, 50, 50),
            store.source(),
            ColdBatchLimits {
                max_series: usize::MAX,
                query: ColdQueryBudget {
                    max_examined_parts: 64,
                    max_candidates: 0,
                    ..QUERY
                },
                window: WindowLimits {
                    max_series_quota: 0,
                    max_backfill_bytes: 0,
                    ..LIMITS
                },
            },
        )
    };
    let batch = read(&ids[..16]).unwrap();
    assert_eq!(batch.series.len(), 16);
    for (item, &id) in batch.series.iter().zip(&ids) {
        assert_eq!(item.series_id, id);
        check_rows(&store, id, window(22, 50, 50), &item.exemplars);
    }
    assert!(read(&ids).is_err());
    assert!(store.gets().is_empty());
}

#[test]
fn historical_cut_requires_visible_definitions_and_its_own_live_index() {
    let store = verified(Store::new());
    let read = |index: &ColdWindowIndex, cut| {
        index.query_tiered_exemplars_batch(
            &store.pool,
            &policy(cut),
            &[A, ALIAS],
            window(cut, 10, 60),
            store.source(),
            BATCH,
        )
    };
    let older = store.index(3);
    let batch = read(&older, 3).unwrap();
    for item in &batch.series {
        check_rows(&store, item.series_id, window(3, 10, 60), &item.exemplars);
        assert_eq!((item.l0_rows, item.staging_rows), (0, 0));
    }
    assert_eq!(store.gets().len(), 2);
    assert!(matches!(
        read(&store.index(2), 2),
        Err(ColdWindowError::Index(ColdIndexError::Storage(
            ContractError::UnknownSeriesId {
                series_id: ALIAS,
                ..
            }
        )))
    ));
    assert!(matches!(
        read(&older, 7),
        Err(ColdWindowError::Index(ColdIndexError::Storage(
            ContractError::ReadWatermarkNotReached { .. }
        )))
    ));
    let stale = ColdWindowError::Index(ColdIndexError::StaleIndex);
    assert_eq!(read(&older, 6).unwrap_err(), stale);
    let twin = verified(Store::new());
    assert_eq!(read(&twin.index(6), 6).unwrap_err(), stale);
    let current = store.index(6);
    let id = store.pool.lock().l0_part_ids(TABLET).unwrap()[0];
    store.pool.lock().sim_step_compact_l0_to_l1(id).unwrap();
    assert_eq!(read(&current, 6).unwrap_err(), stale);
    let fresh = store.index(6);
    store.pool.lock().fence_tablet(TABLET, Epoch(3)).unwrap();
    assert!(read(&fresh, 6).is_err());
    assert!(store.gets().is_empty());
}

#[test]
fn a_gap_in_the_requested_interval_rejects_even_a_staging_only_read() {
    let root = tempdir().unwrap();
    let mut pool = enroll(&root, TimeRange::inclusive(20, 30).unwrap());
    for (seq, id) in [(3, A), (4, ALIAS)] {
        append(
            &mut pool,
            SCOPE,
            seq,
            seq,
            Some(id),
            vec![],
            vec![trace(id, seq, 40, "ready")],
        );
    }
    let store = verified(Store::archive(root, pool));
    let index = store.index(4);
    let read = |start| {
        index.query_tiered_exemplars_batch(
            &store.pool,
            &policy(4),
            &[A, ALIAS],
            window(4, start, 60),
            store.source(),
            BATCH,
        )
    };
    assert!(matches!(
        read(10),
        Err(ColdWindowError::Index(ColdIndexError::Storage(
            ContractError::CoverageGap(_)
        )))
    ));
    let batch = read(31).unwrap();
    assert_eq!(batch.l1_candidates, 0);
    for item in &batch.series {
        assert_eq!(item.staging_rows, 1);
        check_rows(&store, item.series_id, window(4, 31, 60), &item.exemplars);
    }
    assert!(store.gets().is_empty());
}

struct ChangingPool<'a> {
    initial: &'a Mutex<Pool>,
    replacement: &'a Mutex<Pool>,
    change_at: usize,
    calls: Cell<usize>,
}

impl ChangingPool<'_> {
    fn current(&self) -> &Mutex<Pool> {
        let n = self.calls.get() + 1;
        self.calls.set(n);
        if n >= self.change_at {
            self.replacement
        } else {
            self.initial
        }
    }
}

impl SharedPoolLock<RealFs, SimClock> for ChangingPool<'_> {
    type Guard<'a>
        = parking_lot::MutexGuard<'a, Pool>
    where
        Self: 'a;

    fn lock_exclusive(&self) -> Self::Guard<'_> {
        self.current().lock()
    }

    fn try_lock_exclusive(&self) -> Option<Self::Guard<'_>> {
        self.current().try_lock()
    }
}

#[test]
fn switching_pools_at_planning_or_delivery_cannot_mix_identical_catalogs() {
    let store = verified(Store::new());
    let other = Store::new();
    let index = store.index(6);
    for change_at in [2, 3, 4] {
        let pool = ChangingPool {
            initial: &store.pool,
            replacement: &other.pool,
            change_at,
            calls: Cell::new(0),
        };
        let read = index.query_tiered_exemplars_batch(
            &pool,
            &policy(6),
            &[A, ALIAS],
            window(6, 10, 60),
            store.source(),
            BATCH,
        );
        if change_at <= 3 {
            assert_eq!(
                read.unwrap_err(),
                ColdWindowError::Index(ColdIndexError::StaleIndex)
            );
        } else {
            assert_eq!(read.unwrap().series.len(), 2);
        }
        // Hot capture, one guard shared with the cold plan, final check.
        assert_eq!(pool.calls.get(), change_at.min(3));
        assert_eq!(store.gets().len(), if change_at == 2 { 0 } else { 2 });
    }
}

#[test]
fn unlocked_get_can_change_the_pool_but_invalidates_the_entire_batch() {
    for action in [
        DuringGet::Write,
        DuringGet::Checkpoint,
        DuringGet::Compact,
        DuringGet::Fence,
    ] {
        let store = verified(Store::new());
        let index = store.index(6);
        store.observed.lock().action = Some(action);
        let read = index.query_tiered_exemplars_batch(
            &store.pool,
            &policy(6),
            &[ALIAS, A],
            window(6, 10, 60),
            store.source(),
            BATCH,
        );
        assert!(matches!(
            read,
            Err(ColdWindowError::Index(ColdIndexError::StaleIndex))
                | Err(ColdWindowError::Index(ColdIndexError::Storage(
                    ContractError::RoleMismatch { .. }
                )))
        ));
        assert_eq!(store.gets().len(), 2);
    }
}

#[test]
fn every_binding_empty_projection_and_verified_zero_cache_are_required_up_front() {
    let store = Store::new();
    let index = store.index(6);
    let read = |source: ColdWindowSource<'_, Objects>| {
        index.query_tiered_exemplars_batch(
            &store.pool,
            &policy(6),
            &[A, ALIAS],
            window(6, 10, 60),
            source,
            BATCH,
        )
    };
    // A nominally zero cache with no statistics cannot prove its capacity.
    assert!(read(store.source()).is_err());
    let cached = measured_tier(&store, 1 << 20);
    assert!(read(ColdWindowSource {
        tier: &cached,
        ..store.source()
    })
    .is_err());
    let tier = measured_tier(&store, 0);
    let source = || ColdWindowSource {
        tier: &tier,
        ..store.source()
    };
    assert!(read(ColdWindowSource {
        local_root: store.root.path(),
        ..source()
    })
    .is_err());
    let extra = store.projection.path().join("extra");
    fs::write(&extra, b"occupied").unwrap();
    assert!(read(source()).is_err());
    fs::remove_file(extra).unwrap();
    let mut receipts = store.receipts.clone();
    let last = *receipts.keys().next_back().unwrap();
    receipts.remove(&last);
    assert!(read(ColdWindowSource {
        receipts: &receipts,
        ..source()
    })
    .is_err());
    receipts.insert(last, store.receipts.values().next().unwrap().clone());
    assert!(read(ColdWindowSource {
        receipts: &receipts,
        ..source()
    })
    .is_err());
    let original = store.root.path().join(l1_part_filename(last));
    fs::remove_file(original).unwrap();
    assert!(read(source()).is_err());
    assert!(store.gets().is_empty());
}

#[test]
fn corrupt_or_missing_second_object_aborts_both_ids_and_leaves_writes_available() {
    let store = verified(Store::new());
    let request = window(6, 10, 60);
    let before = [A, ALIAS].map(|id| store.ordinary(id, request));
    let index = store.index(6);
    let read = || {
        index.query_tiered_exemplars_batch(
            &store.pool,
            &policy(6),
            &[A, ALIAS],
            request,
            store.source(),
            BATCH,
        )
    };
    let last = store.receipts.values().next_back().unwrap();
    let path = store.objects.path().join(last.object_name());
    let mut bytes = fs::read(&path).unwrap();
    bytes[0] ^= 1;
    fs::write(&path, bytes).unwrap();
    assert!(matches!(
        read(),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::CorruptFormat(_)
        )))
    ));
    assert_eq!(store.gets().len(), 2);
    fs::remove_file(path).unwrap();
    assert!(matches!(
        read(),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::StorageIo(_)
        )))
    ));
    assert_eq!(store.gets().len(), 2);
    assert_eq!([A, ALIAS].map(|id| store.ordinary(id, request)), before);
    append(
        &mut store.pool.lock(),
        SCOPE,
        8,
        8,
        None,
        vec![],
        vec![trace(ALIAS, 8, 50, "new")],
    );
    let hot = window(8, 50, 50);
    let batch = store
        .index(8)
        .query_tiered_exemplars_batch(
            &store.pool,
            &policy(8),
            &[A, ALIAS],
            hot,
            store.source(),
            BATCH,
        )
        .unwrap();
    for item in &batch.series {
        check_rows(&store, item.series_id, hot, &item.exemplars);
    }
    assert_eq!(batch.series[1].exemplars, [trace(ALIAS, 8, 50, "new")]);
    assert!(store.gets().is_empty());
}
