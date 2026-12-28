// SPDX-License-Identifier: Apache-2.0

use super::*;
use hourwing_tablet_store::l1_part::cold::ColdReadBudgetStats;
use tempfile::TempDir;

type Part = (ArchivedPart, SingleScopePartMeta);

fn archived<const N: usize>(samples: [usize; N]) -> (TempDir, TempDir, [Part; N]) {
    let store = tempdir().unwrap();
    let objects = tempdir().unwrap();
    let publisher =
        ColdTier::start(DirectoryObjects::open(objects.path()).unwrap(), LIMIT, 0).unwrap();
    let parts = std::array::from_fn(|i| {
        let meta = seal_sized_l1(store.path(), i as u64 + 1, samples[i]);
        (archive_part(&publisher, store.path(), &meta), meta)
    });
    (store, objects, parts)
}

#[test]
fn shrink_evicts_multiple_parts_in_lru_order_without_io() {
    let (store, objects, [(a, ma), (b, mb), (c, mc)]) = archived([2, 16, 64]);
    let (backend, counts) = ObservedObjects::new(objects.path());
    let tier = ColdTier::start_with_cache_stats(backend, LIMIT, LIMIT).unwrap();
    // Touch A last so that B and C must go, despite A being inserted first.
    for (key, meta) in [(&a, &ma), (&b, &mb), (&c, &mc), (&a, &ma)] {
        drop(tier.open(key, meta).unwrap());
    }

    tier.set_cache_budget(a.bytes());
    let trimmed = ColdCacheStats {
        budget_bytes: a.bytes(),
        resident_bytes: a.bytes(),
        resident_parts: 1,
        hot_hits: 1,
        object_gets: 3,
        fetched_bytes: (a.bytes() + b.bytes() + c.bytes()) as u64,
        evictions: 2,
        evicted_bytes: (b.bytes() + c.bytes()) as u64,
        ..Default::default()
    };
    assert_eq!(tier.cache_stats(), Some(trimmed));
    assert_eq!(tier.cached_bytes(), a.bytes());
    tier.set_cache_budget(a.bytes());
    assert_eq!(tier.cache_stats(), Some(trimmed));
    assert_matches_local(store.path(), &ma, &tier.open(&a, &ma).unwrap());
    assert_eq!(tier.cache_stats().unwrap().hot_hits, 2);
    assert_eq!((counts.gets(), counts.puts()), (3, 0));
}

#[test]
fn zero_evicts_but_only_the_last_reader_releases_the_shared_charge() {
    let (store, objects, [(key, meta)]) = archived([8]);
    let (backend, counts) = ObservedObjects::new(objects.path());
    let len = key.bytes();
    let tier = ColdTier::start_with_shared_body_budget(backend, LIMIT, len, len).unwrap();
    let first = tier.open(&key, &meta).unwrap();
    let last = tier.open(&key, &meta).unwrap();
    tier.set_cache_budget(0);
    assert_eq!(tier.cached_bytes(), 0);
    let empty = ColdCacheStats {
        hot_hits: 1,
        object_gets: 1,
        fetched_bytes: len as u64,
        evictions: 1,
        evicted_bytes: len as u64,
        ..Default::default()
    };
    assert_eq!(tier.cache_stats(), Some(empty));
    assert_matches_local(store.path(), &meta, &first);
    assert!(matches!(
        tier.open(&key, &meta),
        Err(ContractError::StorageIo(_))
    ));
    drop(first);
    assert!(matches!(
        tier.recover_receipt(store.path(), &meta),
        Err(ContractError::StorageIo(_))
    ));
    assert_eq!(
        tier.read_budget_stats(),
        Some(ColdReadBudgetStats {
            budget_bytes: len,
            used_bytes: len,
            rejections: 2,
        })
    );
    assert_eq!(tier.cache_stats(), Some(empty));
    assert_eq!(counts.gets(), 1);
    assert_matches_local(store.path(), &meta, &last);
    drop(last);
    assert_eq!(tier.read_budget_stats().unwrap().used_bytes, 0);

    // A zero cache limit allows a download once the body budget is free.
    assert_matches_local(store.path(), &meta, &tier.open(&key, &meta).unwrap());
    assert_eq!(tier.cached_bytes(), 0);
    assert_eq!(tier.read_budget_stats().unwrap().used_bytes, 0);
    tier.set_cache_budget(len);
    assert_eq!(counts.gets(), 2);
    for _ in 0..2 {
        assert_matches_local(store.path(), &meta, &tier.open(&key, &meta).unwrap());
    }
    assert_eq!((counts.gets(), counts.puts()), (3, 0));
    assert_eq!(
        tier.cache_stats(),
        Some(ColdCacheStats {
            budget_bytes: len,
            resident_bytes: len,
            resident_parts: 1,
            hot_hits: 2,
            object_gets: 3,
            fetched_bytes: (3 * len) as u64,
            budget_bypasses: 1,
            bypassed_bytes: len as u64,
            ..empty
        })
    );
}

#[test]
fn stalled_get_observes_the_new_limit_on_completion() {
    let (store, objects, [(hot, mh), (slow, ms)]) = archived([256, 2]);
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let counts = Arc::new(ObjectCounts::default());
    let backend = StalledGetObjects {
        dir: DirectoryObjects::open(objects.path()).unwrap(),
        counts: counts.clone(),
        stall_key: slow.clone(),
        gate: Mutex::new(Some((entered_tx, release_rx))),
    };
    let total = hot.bytes() + slow.bytes();
    let tier = ColdTier::start_with_read_budget(backend, LIMIT, total, total).unwrap();
    drop(tier.open(&hot, &mh).unwrap());
    let limit = slow.bytes() - 1;
    assert!(hot.bytes() > limit);
    let trimmed = ColdCacheStats {
        budget_bytes: limit,
        object_gets: 1,
        fetched_bytes: hot.bytes() as u64,
        evictions: 1,
        evicted_bytes: hot.bytes() as u64,
        ..Default::default()
    };
    let reader = thread::scope(|scope| {
        let fetch = scope.spawn(|| tier.open(&slow, &ms).unwrap());
        entered_rx.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(tier.read_budget_stats().unwrap().used_bytes, total);
        // Only release the GET after resize has returned and refunded the idle part.
        tier.set_cache_budget(limit);
        assert_eq!(tier.cache_stats(), Some(trimmed));
        assert_eq!(tier.read_budget_stats().unwrap().used_bytes, slow.bytes());
        release_tx.send(()).unwrap();
        fetch.join().unwrap()
    });
    assert_matches_local(store.path(), &ms, &reader);
    assert_eq!(tier.read_budget_stats().unwrap().used_bytes, slow.bytes());
    assert_eq!(
        tier.cache_stats(),
        Some(ColdCacheStats {
            object_gets: 2,
            fetched_bytes: total as u64,
            budget_bypasses: 1,
            bypassed_bytes: slow.bytes() as u64,
            ..trimmed
        })
    );
    assert_eq!((counts.gets(), counts.puts()), (2, 0));
    drop(reader);
    assert_eq!(tier.read_budget_stats().unwrap().used_bytes, 0);
}

#[test]
fn explicit_resize_preserves_disabled_statistics() {
    let (store, objects, [(key, meta)]) = archived([2]);
    let (backend, counts) = ObservedObjects::new(objects.path());
    let tier = ColdTier::start(backend, LIMIT, 0).unwrap();
    tier.set_cache_budget(key.bytes());
    let reader = tier.open(&key, &meta).unwrap();
    assert_eq!(tier.cached_bytes(), key.bytes());
    tier.set_cache_budget(0);
    assert_eq!(tier.cached_bytes(), 0);
    assert_matches_local(store.path(), &meta, &reader);
    assert_eq!(tier.cache_stats(), None);
    assert_eq!(tier.read_budget_stats(), None);
    assert_eq!((counts.gets(), counts.puts()), (1, 0));
}
