// SPDX-License-Identifier: Apache-2.0

#[path = "batch/samples_only.rs"]
mod samples_only;

use super::*;
use hourwing_tablet_store::store_pool::cold_index::window::{
    batch::{ColdBatchLimits, ColdBatchSeries, MAX_BATCH_SERIES},
    ColdWindowIndex,
};
use hourwing_tablet_store::SharedPoolLock;
use std::cell::Cell;
use std::mem::{size_of, size_of_val};

const HOT: SeriesId = SeriesId(4);
const EMPTY: SeriesId = SeriesId(5);
const BATCH: ColdBatchLimits = ColdBatchLimits {
    max_series: MAX_BATCH_SERIES,
    query: ColdQueryBudget {
        max_examined_parts: 64,
        max_candidates: 32,
        max_index_blocks: 64,
    },
    window: LIMITS,
};

fn policy(request: L1Window) -> BTreeMap<SeriesId, L1Window> {
    BTreeMap::from([(A, request), (B, request)])
}

fn observed(store: &Store) -> Observed {
    Observed {
        objects: DirectoryObjects::open(store.objects.path()).unwrap(),
        gets: store.gets.clone(),
        pool: Arc::downgrade(&store.pool),
        write_on_get: store.write_on_get.clone(),
    }
}

fn with_stats(mut store: Store) -> Store {
    store.tier =
        ColdTier::start_with_cache_stats(observed(&store), LIMITS.max_part_bytes, 0).unwrap();
    store
}

fn index(store: &Store, seq: u64) -> ColdWindowIndex {
    store
        .pool
        .lock()
        .build_cold_window_index(
            ColdL1Scope {
                tablet_id: TABLET,
                scope_id: SCOPE,
                watermark: ReadWatermark::new(EPOCH, TabletSeq(seq)),
            },
            ColdIndexBudget {
                max_catalog_parts: 8,
                max_index_bytes: 1 << 16,
            },
        )
        .unwrap()
}

// Compare the original bits as well as the logical value. In particular a
// stale float does not compare equal to itself, and -0.0 compares equal to 0.
fn same(actual: &[TimedSample], expected: &[TimedSample]) {
    assert_eq!(actual.len(), expected.len());
    for (row, want) in actual.iter().zip(expected) {
        assert_eq!(row.series_id, want.series_id);
        assert_eq!(row.timestamp_ms, want.timestamp_ms);
        assert_eq!(row.start_timestamp_ms, want.start_timestamp_ms);
        assert_eq!(row.origin, want.origin);
        match (&row.value, &want.value) {
            (SampleValue::Float(a), SampleValue::Float(b)) => assert_eq!(a.to_bits(), b.to_bits()),
            _ => assert_eq!(row.value, want.value),
        }
    }
}

#[test]
fn one_shared_get_and_one_exclusive_get_match_the_same_full_view_at_each_cut() {
    let store = with_stats(Store::new());
    for seq in 3..=6 {
        let idx = index(&store, seq);
        for (lo, hi) in [(10, 80), (20, 20), (30, 40), (45, 65), (80, 80)] {
            let request = window(seq, lo, hi);
            let full = store
                .pool
                .lock()
                .open_read_view(TABLET, SCOPE, request.watermark)
                .unwrap();
            assert_eq!(full.watermark(), request.watermark);
            let result = idx
                .query_tiered_batch_samples(
                    &store.pool,
                    &policy(request),
                    &[B, A],
                    request,
                    store.source(),
                    BATCH,
                )
                .unwrap();
            assert_eq!(result.watermark, full.watermark());
            assert_eq!(result.series.len(), 2);
            for (item, id) in result.series.iter().zip([B, A]) {
                assert_eq!(item.series_id, id);
                same(
                    &item.samples,
                    &full.query_series_samples(id, request.range).unwrap(),
                );
            }
            let gets = std::mem::take(&mut *store.gets.lock());
            assert_eq!(gets.len(), result.l1.archived_parts);
            assert_eq!(result.l1.archive_bindings, gets.len());
            assert_eq!(result.l1.touched_parts, gets.len());
            assert_eq!(result.l1.local_parts, 0);
            assert_eq!(store.tier.cached_bytes(), 0);
            if (lo, hi) == (10, 80) {
                assert_eq!(gets, store.receipts.values().cloned().collect::<Vec<_>>());
                assert_eq!(result.candidates, 3);
                assert_eq!(
                    result.l1.backfill_bytes,
                    gets.iter().map(ArchivedPart::bytes).sum::<usize>()
                );
                if seq == 6 {
                    assert_eq!(
                        (result.l0_parts, result.l0_rows, result.staging_rows),
                        (1, 4, 4)
                    );
                    assert!(result.l0_pages > 0);
                    assert!(result.series[1]
                        .samples
                        .iter()
                        .all(|r| r.origin.tablet_seq <= 6));
                    let single = store
                        .index(seq)
                        .query_tiered_samples(
                            &store.pool,
                            A,
                            request,
                            store.source(),
                            QUERY,
                            LIMITS,
                        )
                        .unwrap();
                    same(&result.series[1].samples, &single.samples);
                    store.expect_both_gets();
                }
            }
            if lo == 80 {
                assert!(gets.is_empty());
                assert!(result.series.iter().all(|s| s.samples.is_empty()));
            }
        }
    }
}

#[test]
fn exact_origin_ties_keep_file_page_and_append_order_and_require_the_frame_commit() {
    let store = with_stats(store_with_origin_ties());
    let request = window(3, 10, 40);
    let full = store
        .pool
        .lock()
        .open_read_view(TABLET, SCOPE, request.watermark)
        .unwrap();
    let result = index(&store, 3)
        .query_tiered_batch_samples(
            &store.pool,
            &policy(request),
            &[A, B],
            request,
            store.source(),
            BATCH,
        )
        .unwrap();
    assert_eq!((result.candidates, result.l1.archived_parts), (2, 1));
    assert_eq!((result.l0_rows, result.staging_rows), (2, 1));
    store.expect_both_gets();
    for (item, id) in result.series.iter().zip([A, B]) {
        same(
            &item.samples,
            &full.query_series_samples(id, request.range).unwrap(),
        );
    }
    // All origins are identical. The uncommitted frame 4 contains 10, 30
    // and 40 with that same origin and must not contribute any of them.
    same(
        &result.series[0].samples,
        &[
            point(1, 10),
            TimedSample {
                value: SampleValue::Float(2.0),
                ..point(1, 20)
            },
            TimedSample {
                value: SampleValue::Float(3.0),
                ..point(1, 30)
            },
        ],
    );
}

fn mixed() -> Store {
    let store = with_stats(Store::new());
    {
        let mut pool = store.pool.lock();
        append(
            &mut pool,
            SCOPE,
            8,
            8,
            &[HOT, EMPTY],
            vec![
                point(8, 30),
                TimedSample {
                    series_id: B,
                    ..histogram(8, 30)
                },
                TimedSample {
                    series_id: HOT,
                    ..point(8, 25)
                },
                TimedSample {
                    series_id: EMPTY,
                    ..point(8, 200)
                },
            ],
        );
        assert_eq!(pool.sim_step_checkpoint_l0().unwrap().len(), 1);
        append(
            &mut pool,
            SCOPE,
            9,
            9,
            &[],
            vec![
                point(9, 30),
                TimedSample {
                    series_id: B,
                    ..point(9, 30)
                },
                TimedSample {
                    series_id: B,
                    value: SampleValue::Float(-0.0),
                    origin: OriginSeq::new(EPOCH, TabletSeq(9), 1),
                    ..point(9, 30)
                },
                TimedSample {
                    series_id: HOT,
                    ..histogram(9, 75)
                },
            ],
        );
    }
    store
}

#[test]
fn two_hot_ids_share_an_object_and_a_page_with_empty_and_hot_only_neighbors() {
    let store = mixed();
    let request = window(9, 10, 90);
    let idx = index(&store, 9);
    let full = store
        .pool
        .lock()
        .open_read_view(TABLET, SCOPE, request.watermark)
        .unwrap();
    let mut grants = policy(request);
    grants.insert(HOT, request);
    grants.insert(EMPTY, request);
    let ids = [B, EMPTY, HOT, A];
    let mut limits = BATCH;
    limits.window.max_series_quota = 3;
    let result = idx
        .query_tiered_batch_samples(&store.pool, &grants, &ids, request, store.source(), limits)
        .unwrap();
    assert_eq!(result.series.len(), ids.len());
    for (item, id) in result.series.iter().zip(ids) {
        assert_eq!(item.series_id, id);
        same(
            &item.samples,
            &full.query_series_samples(id, request.range).unwrap(),
        );
    }
    assert!(result.series[1].samples.is_empty());
    assert_eq!((result.l0_parts, result.staging_rows), (2, 4));
    assert_eq!(result.l0_pages, 2);
    assert_eq!(result.l1.archived_parts, 2);
    store.expect_both_gets();

    // B is unrequested and still counts in the shared L1 part. The hot-only
    // ID needs one additional slot. A's L1 and hot rows share one slot.
    grants.remove(&B);
    let read = |limits| {
        idx.query_tiered_batch_samples(
            &store.pool,
            &grants,
            &[HOT, A],
            request,
            store.source(),
            limits,
        )
    };
    assert!(matches!(
        read(BATCH),
        Err(ColdWindowError::Read(
            WindowQueryError::SeriesQuotaExceeded { .. }
        ))
    ));
    store.expect_both_gets();
    let pair = read(limits).unwrap();
    assert_eq!(pair.series.len(), 2);
    same(&pair.series[0].samples, &result.series[2].samples);
    same(&pair.series[1].samples, &result.series[3].samples);
    store.expect_both_gets();

    let narrow = window(9, 75, 75);
    let mut none = BATCH;
    none.window.max_series_quota = 0;
    assert!(matches!(
        idx.query_tiered_batch_samples(
            &store.pool,
            &BTreeMap::from([(HOT, narrow), (EMPTY, narrow)]),
            &[EMPTY, HOT],
            narrow,
            store.source(),
            none,
        ),
        Err(ColdWindowError::Read(
            WindowQueryError::SeriesQuotaExceeded { .. }
        ))
    ));
    assert!(store.gets.lock().is_empty());
}

#[test]
fn exact_grants_directory_membership_and_commit_are_required_even_on_a_miss() {
    let store = with_stats(Store::new());
    let idx = index(&store, 6);
    let request = window(6, 10, 80);
    let read = |grants: &BTreeMap<_, _>, ids: &[SeriesId], max_series| {
        idx.query_tiered_batch_samples(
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
    let mut grants = policy(request);
    for ids in [&[][..], &[A, B, A][..]] {
        assert!(read(&grants, ids, MAX_BATCH_SERIES).is_err());
    }
    assert!(read(&grants, &[A, B], 1).is_err());
    let many = (1..=17).map(SeriesId).collect::<Vec<_>>();
    let all = many.iter().map(|&id| (id, request)).collect();
    assert!(matches!(
        read(&all, &many, usize::MAX),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::InvalidArgument(_)
        )))
    ));
    grants.remove(&B);
    assert!(read(&grants, &[A, B], 2).is_err());
    for wrong in [
        window(6, 11, 80),
        window(6, 9, 80),
        window(5, 10, 80),
        L1Window {
            scope_id: OTHER,
            ..request
        },
        L1Window {
            tablet_id: TabletId(2),
            ..request
        },
    ] {
        grants.insert(B, wrong);
        assert!(read(&grants, &[A, B], 2).is_err());
    }
    grants.insert(FOREIGN, request);
    assert!(matches!(
        read(&grants, &[A, FOREIGN], 2),
        Err(ColdWindowError::Index(ColdIndexError::Storage(
            ContractError::UnknownSeriesId { .. }
        )))
    ));

    let miss = |idx: &ColdWindowIndex, seq| {
        let window = window(seq, 90, 90);
        idx.query_tiered_batch_samples(
            &store.pool,
            &policy(window),
            &[A, B],
            window,
            store.source(),
            BATCH,
        )
    };
    assert!(matches!(
        miss(&index(&store, 2), 2),
        Err(ColdWindowError::Index(ColdIndexError::Storage(
            ContractError::UnknownSeriesId { .. }
        )))
    ));
    assert!(matches!(
        miss(&idx, 7),
        Err(ColdWindowError::Index(ColdIndexError::Storage(
            ContractError::ReadWatermarkNotReached { .. }
        )))
    ));
    assert_eq!(
        miss(&idx, 5).unwrap_err(),
        ColdWindowError::Index(ColdIndexError::StaleIndex)
    );
    let part = store.pool.lock().l0_part_ids(TABLET).unwrap()[0];
    store.pool.lock().sim_step_compact_l0_to_l1(part).unwrap();
    assert_eq!(
        miss(&idx, 6).unwrap_err(),
        ColdWindowError::Index(ColdIndexError::StaleIndex)
    );
    let current = index(&store, 6);
    store.pool.lock().fence_tablet(TABLET, Epoch(3)).unwrap();
    assert!(miss(&current, 6).is_err());
    assert!(store.gets.lock().is_empty());
}

#[test]
fn sixteen_granted_ids_can_include_misses_without_spending_visible_series_slots() {
    let store = with_stats(Store::new());
    let request = window(8, 110, 110);
    let mut grants = policy(request);
    let new: Vec<_> = (4..=17).map(SeriesId).collect();
    let mut rows = Vec::new();
    for &id in &new {
        grants.insert(id, request);
        rows.push(TimedSample {
            series_id: id,
            ..point(8, 110)
        });
    }
    append(&mut store.pool.lock(), SCOPE, 8, 8, &new, rows);
    let ids = [B, A]
        .into_iter()
        .chain(new.iter().copied())
        .collect::<Vec<_>>();
    let mut limits = BATCH;
    limits.window.max_series_quota = new.len();
    let idx = index(&store, 8);
    let read = |limits| {
        idx.query_tiered_batch_samples(&store.pool, &grants, &ids, request, store.source(), limits)
    };
    let result = read(limits).unwrap();
    assert_eq!(result.series.len(), MAX_BATCH_SERIES);
    assert!(result.series[..2].iter().all(|s| s.samples.is_empty()));
    assert_eq!(result.staging_rows, new.len());
    assert_eq!(result.l1.archived_parts, 0);
    for (item, &id) in result.series[2..].iter().zip(&new) {
        same(
            &item.samples,
            &[TimedSample {
                series_id: id,
                ..point(8, 110)
            }],
        );
    }
    limits.window.max_series_quota -= 1;
    assert!(matches!(
        read(limits),
        Err(ColdWindowError::Read(
            WindowQueryError::SeriesQuotaExceeded { .. }
        ))
    ));
    assert!(store.gets.lock().is_empty());
}

#[test]
fn reopening_the_same_files_invalidates_the_old_directory_even_on_a_miss() {
    let mut store = store_with_origin_ties();
    let old = index(&store, 3);
    let generation = store
        .pool
        .lock()
        .tablet_directory_reset_gen(TABLET)
        .unwrap();
    drop(store.pool);
    store.pool = Arc::new(Mutex::new(
        Pool::open(
            RealFs::default(),
            store.root.path(),
            Arc::new(SimClock::new(1_000_000)),
            TabletPoolConfig::default(),
        )
        .unwrap(),
    ));
    let store = with_stats(store);
    assert_ne!(
        store
            .pool
            .lock()
            .tablet_directory_reset_gen(TABLET)
            .unwrap(),
        generation
    );
    let request = window(3, 90, 90);
    let read = |idx: &ColdWindowIndex| {
        idx.query_tiered_batch_samples(
            &store.pool,
            &policy(request),
            &[A, B],
            request,
            store.source(),
            BATCH,
        )
    };
    assert_eq!(
        read(&old).unwrap_err(),
        ColdWindowError::Index(ColdIndexError::StaleIndex)
    );
    let fresh = read(&index(&store, 3)).unwrap();
    assert_eq!(fresh.series.len(), 2);
    assert!(fresh.series.iter().all(|s| s.samples.is_empty()));
    assert!(store.gets.lock().is_empty());
}

#[test]
fn aggregate_limits_include_hot_slots_repeated_candidates_and_unique_object_bodies() {
    let store = with_stats(Store::new());
    let idx = index(&store, 6);
    let request = window(6, 10, 80);
    let read = |req, limits| {
        idx.query_tiered_batch_samples(
            &store.pool,
            &policy(req),
            &[A, B],
            req,
            store.source(),
            limits,
        )
    };
    let bytes = store
        .receipts
        .values()
        .map(ArchivedPart::bytes)
        .sum::<usize>();
    let first = read(request, BATCH).unwrap();
    store.expect_both_gets();
    let exact = ColdBatchLimits {
        max_series: 2,
        query: ColdQueryBudget {
            // Catalog pass (3), L0 admission and read (2), L1 bounds (2).
            max_examined_parts: 7 + first.l1.examined_parts,
            max_candidates: 3 + first.candidates,
            ..BATCH.query
        },
        window: WindowLimits {
            max_selected_rows: 17, // 6 staged, 4 in the L0 section, 7 in L1
            max_parts: 3,
            max_backfill_bytes: bytes,
            ..LIMITS
        },
    };
    let at_limit = read(request, exact).unwrap();
    same(&at_limit.series[0].samples, &first.series[0].samples);
    same(&at_limit.series[1].samples, &first.series[1].samples);
    store.expect_both_gets();
    for query in [
        ColdQueryBudget {
            max_candidates: exact.query.max_candidates - 1,
            ..exact.query
        },
        ColdQueryBudget {
            max_examined_parts: exact.query.max_examined_parts - 1,
            ..exact.query
        },
        ColdQueryBudget {
            max_index_blocks: 0,
            ..exact.query
        },
    ] {
        assert_eq!(
            read(request, ColdBatchLimits { query, ..exact }).unwrap_err(),
            ColdWindowError::Index(ColdIndexError::QueryBudget)
        );
    }
    for window in [
        WindowLimits {
            max_selected_rows: 16,
            ..exact.window
        },
        WindowLimits {
            max_parts: 2,
            ..exact.window
        },
        WindowLimits {
            max_part_bytes: 1,
            ..exact.window
        },
        WindowLimits {
            max_backfill_bytes: bytes - 1,
            ..exact.window
        },
        WindowLimits {
            max_payload_bytes: 1,
            ..exact.window
        },
    ] {
        assert!(read(request, ColdBatchLimits { window, ..exact }).is_err());
    }
    // The exact hot slots and histogram body still omit its variable buckets.
    let mut no_buckets = BATCH;
    no_buckets.window.max_payload_bytes = size_of_val(first.series.as_slice())
        + 2 * size_of::<ColdBatchSeries>()
        + 6 * (size_of::<((SeriesId, i64), TimedSample)>() + 2 * size_of::<TimedSample>())
        + size_of::<([usize; 2], Histogram)>();
    assert_eq!(
        read(window(6, 65, 65), no_buckets).unwrap_err(),
        ColdWindowError::Index(ColdIndexError::QueryBudget)
    );
    assert!(store.gets.lock().is_empty());

    // At 40 only floats survive the filters. Charge all ten hot slots,
    // then one projected cold row which loses the cross-layer tie on time.
    let overlap = window(6, 40, 40);
    let mut payload = BATCH;
    payload.window.max_payload_bytes = size_of_val(first.series.as_slice())
        + 2 * size_of::<ColdBatchSeries>()
        + 11 * (size_of::<((SeriesId, i64), TimedSample)>() + 2 * size_of::<TimedSample>());
    same(
        &read(overlap, payload).unwrap().series[0].samples,
        &store.ordinary(overlap),
    );
    payload.window.max_payload_bytes -= 1;
    assert_eq!(
        read(overlap, payload).unwrap_err(),
        ColdWindowError::Index(ColdIndexError::QueryBudget)
    );
}

#[test]
fn projection_stats_receipts_and_every_selected_file_are_mandatory() {
    let mut store = Store::new();
    let request = window(6, 10, 80);
    let idx = index(&store, 6);
    let read = |s: &Store| {
        idx.query_tiered_batch_samples(
            &s.pool,
            &policy(request),
            &[A, B],
            request,
            s.source(),
            BATCH,
        )
    };
    assert!(read(&store).is_err()); // stats disabled
    store.tier =
        ColdTier::start_with_cache_stats(observed(&store), LIMITS.max_part_bytes, 4096).unwrap();
    assert!(read(&store).is_err());
    let mut store = with_stats(store);
    let (_, second) = store.receipts.last_key_value().unwrap();
    let second = second.clone();
    let first_id = *store.receipts.keys().next().unwrap();
    let name = l1_part_filename(first_id);
    fs::copy(
        store.root.path().join(&name),
        store.projection.path().join(&name),
    )
    .unwrap();
    assert!(read(&store).is_err());
    fs::remove_file(store.projection.path().join(name)).unwrap();
    let first = store.receipts.remove(&first_id).unwrap();
    assert!(read(&store).is_err());
    store.receipts.insert(first_id, second.clone());
    assert!(read(&store).is_err());
    store.receipts.insert(first_id, first);
    assert!(store.gets.lock().is_empty());

    // A successful read must not mask a later bad object or local page.
    let before = store.ordinary(request);
    same(&read(&store).unwrap().series[0].samples, &before);
    store.expect_both_gets();
    let path = store.objects.path().join(second.object_name());
    let mut bytes = fs::read(&path).unwrap();
    bytes[0] ^= 1;
    fs::write(&path, &bytes).unwrap();
    assert!(matches!(
        read(&store),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::CorruptFormat(_)
        )))
    ));
    store.expect_both_gets();
    fs::remove_file(&path).unwrap();
    assert!(matches!(
        read(&store),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::StorageIo(_)
        )))
    ));
    store.expect_both_gets();
    bytes[0] ^= 1;
    fs::write(path, bytes).unwrap();
    let part = store.pool.lock().l0_parts(TABLET).unwrap().pop().unwrap();
    let path = store.root.path().join(l0_part_filename(part.part_id));
    let mut bytes = fs::read(&path).unwrap();
    bytes[part.section_for_scope(SCOPE).unwrap().page_offset as usize] ^= 1;
    fs::write(path, bytes).unwrap();
    assert!(matches!(
        read(&store),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::CorruptFormat(_)
        )))
    ));
    assert!(store.gets.lock().is_empty());
}

// Replacing the L0 catalog changes neither durable nor committed sequence.
// The pin must detect this publication in addition to ordinary writes.
struct CompactDuringGet {
    inner: Observed,
    first: AtomicBool,
}

impl PartObjects for CompactDuringGet {
    fn put_if_absent(&self, _: &ArchivedPart, _: &[u8]) -> io::Result<()> {
        panic!("unexpected publication")
    }

    fn get(&self, part: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        if self.first.swap(false, Ordering::SeqCst) {
            let pool = self.inner.pool.upgrade().unwrap();
            let mut pool = pool.try_lock().expect("GET holds the pool");
            let before = pool.manifest_seq();
            let id = pool.l0_part_ids(TABLET).unwrap()[0];
            pool.sim_step_compact_l0_to_l1(id).unwrap();
            assert!(pool.manifest_seq() > before);
            let fence = pool.tablet_fence_state(TABLET).unwrap();
            assert_eq!(
                (fence.committed_seq, fence.durable_seq),
                (TabletSeq(6), TabletSeq(7))
            );
        }
        self.inner.get(part, dst)
    }
}

#[test]
fn write_or_catalog_publication_during_get_discards_the_entire_batch() {
    let store = with_stats(Store::new());
    let request = window(6, 10, 90);
    let stale = ColdWindowError::Index(ColdIndexError::StaleIndex);
    store.write_on_get.store(true, Ordering::SeqCst);
    let read = |seq| {
        let request = window(seq, 10, 90);
        index(&store, seq).query_tiered_batch_samples(
            &store.pool,
            &policy(request),
            &[B, A],
            request,
            store.source(),
            BATCH,
        )
    };
    assert_eq!(read(6).unwrap_err(), stale);
    store.expect_both_gets();
    let retry = read(8).unwrap();
    same(&retry.series[1].samples, &store.ordinary(window(8, 10, 90)));
    assert!(retry.series[1].samples.contains(&point(8, 90)));
    store.expect_both_gets();

    let store = Store::new();
    let tier = ColdTier::start_with_cache_stats(
        CompactDuringGet {
            inner: observed(&store),
            first: AtomicBool::new(true),
        },
        LIMITS.max_part_bytes,
        0,
    )
    .unwrap();
    let source = ColdWindowSource {
        local_root: store.projection.path(),
        tier: &tier,
        receipts: &store.receipts,
    };
    assert_eq!(
        index(&store, 6)
            .query_tiered_batch_samples(
                &store.pool,
                &policy(request),
                &[A, B],
                request,
                source,
                BATCH,
            )
            .unwrap_err(),
        stale
    );
    store.expect_both_gets();
}

// Both pools have the same route, cut and file numbers. Return the other
// pool for precisely one acquisition, so checking only the ends is unsafe.
struct SwitchingLock<'a> {
    normal: &'a Mutex<Pool>,
    other: &'a Mutex<Pool>,
    switch_at: usize,
    calls: Cell<usize>,
}

impl SwitchingLock<'_> {
    fn next(&self) -> &Mutex<Pool> {
        let n = self.calls.get() + 1;
        self.calls.set(n);
        if n == self.switch_at {
            self.other
        } else {
            self.normal
        }
    }
}

impl SharedPoolLock<RealFs, SimClock> for SwitchingLock<'_> {
    type Guard<'a>
        = parking_lot::MutexGuard<'a, Pool>
    where
        Self: 'a;

    fn lock_exclusive(&self) -> Self::Guard<'_> {
        self.next().lock()
    }

    fn try_lock_exclusive(&self) -> Option<Self::Guard<'_>> {
        self.next().try_lock()
    }
}

#[test]
fn planning_uses_the_checked_guard_and_both_boundaries_reject_a_different_pool() {
    let store = with_stats(Store::new());
    let other = with_stats(Store::new());
    let request = window(6, 10, 80);
    for switch_at in [2, 3, 4] {
        let lock = SwitchingLock {
            normal: &store.pool,
            other: &other.pool,
            switch_at,
            calls: Cell::new(0),
        };
        let source = if switch_at == 2 { &other } else { &store };
        let result = index(source, 6).query_tiered_batch_samples(
            &lock,
            &policy(request),
            &[B, A],
            request,
            source.source(),
            BATCH,
        );
        if switch_at < 4 {
            assert_eq!(
                result.unwrap_err(),
                ColdWindowError::Index(ColdIndexError::StaleIndex)
            );
        } else {
            assert_eq!(result.unwrap().series.len(), 2);
        }
        assert_eq!(lock.calls.get(), switch_at.min(3));
        if switch_at != 2 {
            store.expect_both_gets();
        }
        assert!(other.gets.lock().is_empty());
    }
}
