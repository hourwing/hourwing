// SPDX-License-Identifier: Apache-2.0

use super::*;

fn fresh_tier(store: &Store) -> ColdTier<Observed> {
    // Every object fits alone. Admitting the largest must displace the hot
    // part, or the hot part itself fills the cache before the scan.
    let capacity = [5, 6, 7, 9]
        .map(|seq| store.receipt(seq).bytes())
        .into_iter()
        .max()
        .unwrap();
    let objects = Observed {
        objects: DirectoryObjects::open(store.objects.path()).unwrap(),
        gets: store.gets.clone(),
        pool: Arc::downgrade(&store.pool),
    };
    ColdTier::start_with_cache_stats(objects, LIMITS.max_part_bytes, capacity).unwrap()
}

#[test]
fn indexed_scan_keeps_the_hot_part_and_refetches_only_selected_misses() {
    let mut store = Store::new();
    let index = store.index(9);
    let next = store.index(10);
    let hot = window(9, 2_000_000, 2_000_001);
    let later = window(10, 2_000_000, 2_000_001);
    let scan = window(9, 0, 1);
    let hot_bytes = store.receipt(9).bytes();
    let scan_bytes: usize = (5..=7).map(|seq| store.receipt(seq).bytes()).sum();

    // Compare each ordinary result against the full retained catalog. Part 9
    // contains both sides of the cut. Part 7 overwrites a local point in 2.
    store.tier = fresh_tier(&store);
    let warm = store.compare(&index, A, hot, QUERY);
    let mixed = store.compare(&index, A, scan, QUERY);
    assert_eq!(store.compare(&index, A, hot, QUERY), warm);
    let latest = store.compare(&next, A, later, QUERY);
    assert_eq!(warm.samples[0].origin.tablet_seq, 9);
    assert_eq!(latest.samples[0].origin.tablet_seq, 10);
    assert_eq!(warm.exemplars.len(), 1);
    assert_eq!(latest.exemplars.len(), 2);
    assert_eq!(mixed.samples[0].origin.tablet_seq, 7);
    assert_eq!(mixed.exemplars.len(), 3);
    assert_eq!(mixed.access.local_parts, 1);
    assert_eq!(mixed.access.exemplar_additions, 2);
    assert_eq!(mixed.access.backfill_bytes, scan_bytes);
    store.expect_gets(&[9, 5, 6, 7, 9]);
    let normal = store.tier.cache_stats().unwrap();
    assert_eq!(normal.object_gets, 5);
    assert_eq!(normal.fetched_bytes, (2 * hot_bytes + scan_bytes) as u64);

    store.tier = fresh_tier(&store);
    assert_eq!(store.compare(&index, A, hot, QUERY), warm);
    let read = |idx: &ColdWindowIndex, request| {
        idx.query_series_no_admit(&store.pool, A, request, store.source(), QUERY, LIMITS)
            .unwrap()
    };
    assert_eq!(read(&index, scan), mixed);
    assert_eq!(store.compare(&index, A, hot, QUERY), warm);
    assert_eq!(read(&next, later), latest);
    store.expect_gets(&[9, 5, 6, 7]);
    let stats = store.tier.cache_stats().unwrap();
    assert_eq!(stats.object_gets, 4);
    assert_eq!(stats.fetched_bytes, (hot_bytes + scan_bytes) as u64);
    assert_eq!(stats.hot_hits, 2);
    assert_eq!(stats.evictions, 0);
    assert_eq!(stats.resident_bytes, hot_bytes);

    assert_eq!(read(&index, scan), mixed);
    // Reusing the same cached bytes after a newer read must honor the old cut.
    assert_eq!(read(&index, hot), warm);
    store.expect_gets(&[5, 6, 7]);
    let again = store.tier.cache_stats().unwrap();
    assert_eq!(again.object_gets, 7);
    assert_eq!(again.fetched_bytes, (hot_bytes + 2 * scan_bytes) as u64);
    assert_eq!(again.hot_hits, 3);
    assert_eq!(again.budget_bypasses, 0);
}

#[test]
fn scan_requires_bindings_for_conservative_candidates_and_enforces_limits_before_get() {
    let store = Store::new();
    let index = store.index(9);
    let scan = window(9, 0, 1);
    let read = |receipts: &BTreeMap<u64, ArchivedPart>, budget, limits| {
        let source = ColdWindowSource {
            receipts,
            ..store.source()
        };
        index.query_series_no_admit(&store.pool, A, scan, source, budget, limits)
    };
    let mut receipts = store.receipts.clone();
    // A precise probe can exclude part 3. Headers alone cannot.
    receipts.remove(&store.catalog[2].part_id);
    let mixed = read(&receipts, QUERY, LIMITS).unwrap();
    store.expect_gets(&[5, 6, 7]);
    let newer = window(10, 0, 1);
    assert_eq!(
        index
            .query_series_no_admit(&store.pool, A, newer, store.source(), QUERY, LIMITS)
            .unwrap_err(),
        ColdWindowError::Index(ColdIndexError::StaleIndex)
    );
    let headers = ColdQueryBudget {
        max_index_blocks: 0,
        ..QUERY
    };
    let unbound = ColdWindowError::Read(WindowQueryError::Contract(
        ContractError::InvalidArgument("unbound L1 projection part"),
    ));
    assert_eq!(read(&receipts, headers, LIMITS).unwrap_err(), unbound);
    let last = store.catalog[6].part_id;
    receipts.remove(&last);
    assert_eq!(read(&receipts, QUERY, LIMITS).unwrap_err(), unbound);
    receipts.insert(last, store.receipt(6).clone());
    assert!(matches!(
        read(&receipts, QUERY, LIMITS),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::CorruptFormat(_)
        )))
    ));

    let short = ColdQueryBudget {
        max_candidates: mixed.access.touched_parts - 1,
        ..QUERY
    };
    assert_eq!(
        read(&store.receipts, short, LIMITS).unwrap_err(),
        ColdWindowError::Index(ColdIndexError::QueryBudget)
    );
    for limits in [
        WindowLimits {
            max_backfill_bytes: mixed.access.backfill_bytes - 1,
            ..LIMITS
        },
        WindowLimits {
            max_selected_rows: 13,
            ..LIMITS
        },
    ] {
        assert!(matches!(
            read(&store.receipts, QUERY, limits),
            Err(ColdWindowError::Read(WindowQueryError::Contract(
                ContractError::InvalidArgument(_)
            )))
        ));
    }
    store.expect_gets(&[]);
}
