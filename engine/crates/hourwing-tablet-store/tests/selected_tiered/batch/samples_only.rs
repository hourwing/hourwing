// SPDX-License-Identifier: Apache-2.0

use super::*;

#[test]
fn uncertain_parts_count_against_the_budget_and_require_verified_objects() {
    let mut store = with_stats(Store::new());
    let idx = index(&store, 6);
    let request = window(6, 10, 20);
    let read = |store: &Store, limits| {
        idx.query_tiered_batch_samples_only(
            &store.pool,
            &policy(request),
            &[B],
            request,
            store.source(),
            limits,
        )
    };
    // Only the second part contains B. No hot rows overlap the window.
    let precise = read(&store, BATCH).unwrap();
    let (&second, receipt) = store.receipts.last_key_value().unwrap();
    let receipt = receipt.clone();
    assert_eq!(std::mem::take(&mut *store.gets.lock()), [receipt.clone()]);
    let mut headers = BATCH;
    headers.query.max_index_blocks = 0;
    headers.query.max_candidates = 4; // Two pins plus two header candidates.
    let conservative = read(&store, headers).unwrap();
    store.expect_both_gets();
    assert_eq!(conservative.l1.unverified_parts, 2);
    assert_eq!(conservative.candidates, 2);
    same(&conservative.series[0].samples, &precise.series[0].samples);
    let mut short = headers;
    short.query.max_candidates -= 1;
    assert_eq!(
        read(&store, short).unwrap_err(),
        ColdWindowError::Index(ColdIndexError::QueryBudget)
    );

    let first = *store.receipts.keys().next().unwrap();
    store.receipts.remove(&first);
    let unbound = ColdWindowError::Read(WindowQueryError::Contract(
        ContractError::InvalidArgument("unbound cold batch part"),
    ));
    assert_eq!(read(&store, headers).unwrap_err(), unbound);
    store.receipts.insert(first, receipt.clone());
    assert!(matches!(
        read(&store, headers),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::CorruptFormat(_)
        )))
    ));
    assert!(store.gets.lock().is_empty());

    // With enough probes the first part is excluded, but the required
    // second part must still bind to the retained original and match it.
    store.receipts.remove(&second);
    assert_eq!(read(&store, BATCH).unwrap_err(), unbound);
    assert!(store.gets.lock().is_empty());
    store.receipts.insert(second, receipt.clone());
    let path = store.objects.path().join(receipt.object_name());
    let mut bytes = fs::read(&path).unwrap();
    bytes[0] ^= 1;
    fs::write(&path, bytes).unwrap();
    assert!(matches!(
        read(&store, BATCH),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::CorruptFormat(_)
        )))
    ));
    fs::remove_file(path).unwrap();
    assert!(matches!(
        read(&store, BATCH),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::StorageIo(_)
        )))
    ));
    assert_eq!(*store.gets.lock(), [receipt.clone(), receipt]);
}

#[test]
fn exact_grants_and_a_live_cut_are_required_through_the_final_get() {
    let store = with_stats(Store::new());
    let idx = index(&store, 6);
    let request = window(6, 10, 80);
    let read = |req, grants: &BTreeMap<_, _>, id| {
        idx.query_tiered_batch_samples_only(
            &store.pool,
            grants,
            &[B, id],
            req,
            store.source(),
            BATCH,
        )
    };
    let mut missing = policy(request);
    missing.remove(&A);
    assert!(read(request, &missing, A).is_err());
    missing.insert(A, window(6, 9, 80));
    assert!(read(request, &missing, A).is_err());
    missing.insert(FOREIGN, request);
    assert!(matches!(
        read(request, &missing, FOREIGN),
        Err(ColdWindowError::Index(ColdIndexError::Storage(
            ContractError::UnknownSeriesId { .. }
        )))
    ));
    let stale = ColdWindowError::Index(ColdIndexError::StaleIndex);
    let older = window(5, 10, 80);
    assert_eq!(read(older, &policy(older), A).unwrap_err(), stale);
    let future = window(7, 10, 80);
    assert!(matches!(
        read(future, &policy(future), A),
        Err(ColdWindowError::Index(ColdIndexError::Storage(
            ContractError::ReadWatermarkNotReached { .. }
        )))
    ));
    assert!(store.gets.lock().is_empty());

    // The real backend acquires the pool lock and publishes during GET.
    store.write_on_get.store(true, Ordering::SeqCst);
    assert_eq!(read(request, &policy(request), A).unwrap_err(), stale);
    store.expect_both_gets();
}
