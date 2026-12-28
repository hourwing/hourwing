// SPDX-License-Identifier: Apache-2.0

use super::*;
use hourwing_tablet_store::l1_part::cold::ColdReadBudgetStats;

fn archive_pair(store: &Path, objects: &Path) -> [(ArchivedPart, SingleScopePartMeta); 2] {
    let publisher = ColdTier::start(DirectoryObjects::open(objects).unwrap(), LIMIT, 0).unwrap();
    let mut pool = open_pool(store);
    [1, 3].map(|seq| {
        write_committed(&mut pool, seq);
        write_committed(&mut pool, seq + 1);
        let meta = seal_pool_l1(&mut pool);
        (archive_part(&publisher, store, &meta), meta)
    })
}

fn assert_gets(counts: &ObjectCounts, gets: usize, bytes: usize) {
    assert_eq!(counts.gets(), gets);
    assert_eq!(counts.get_bytes.load(Ordering::SeqCst), bytes);
}

#[test]
fn scanning_b_preserves_hot_a_and_fetches_b_again() {
    let store = tempdir().unwrap();
    let objects = tempdir().unwrap();
    let [(a, ma), (b, mb)] = archive_pair(store.path(), objects.path());
    let capacity = a.bytes().max(b.bytes());
    let both = a.bytes() + b.bytes();

    // Ordinary A/B/A reads replace the sole resident on each miss.
    let (backend, counts) = ObservedObjects::new(objects.path());
    let normal = ColdTier::start_with_cache_stats(backend, LIMIT, capacity).unwrap();
    for (part, meta) in [(&a, &ma), (&b, &mb), (&a, &ma)] {
        assert_matches_local(store.path(), meta, &normal.open(part, meta).unwrap());
    }
    assert_gets(&counts, 3, both + a.bytes());
    let stats = normal.cache_stats().unwrap();
    assert_eq!(stats.evictions, 2);
    assert_eq!(stats.object_gets, 3);
    assert_eq!(stats.fetched_bytes, (both + a.bytes()) as u64);

    // Exercise both fill paths with enough body memory to avoid forced reclamation.
    for budgeted in [false, true] {
        let (backend, counts) = ObservedObjects::new(objects.path());
        let tier = if budgeted {
            ColdTier::start_with_shared_body_budget(backend, LIMIT, capacity, both)
        } else {
            ColdTier::start_with_cache_stats(backend, LIMIT, capacity)
        }
        .unwrap()
        .with_object_stats();
        assert_matches_local(store.path(), &ma, &tier.open(&a, &ma).unwrap());
        assert_matches_local(store.path(), &mb, &tier.open_no_admit(&b, &mb).unwrap());
        assert_matches_local(store.path(), &ma, &tier.open(&a, &ma).unwrap());
        assert_gets(&counts, 2, both);
        let hot = ColdCacheStats {
            budget_bytes: capacity,
            resident_bytes: a.bytes(),
            resident_parts: 1,
            hot_hits: 1,
            object_gets: 2,
            fetched_bytes: both as u64,
            ..Default::default()
        };
        assert_eq!(tier.cache_stats(), Some(hot));

        assert_matches_local(store.path(), &mb, &tier.open_no_admit(&b, &mb).unwrap());
        assert_gets(&counts, 3, both + b.bytes());
        assert_matches_local(store.path(), &ma, &tier.open_no_admit(&a, &ma).unwrap());
        assert_gets(&counts, 3, both + b.bytes());
        assert_eq!(
            tier.cache_stats(),
            Some(ColdCacheStats {
                hot_hits: 2,
                object_gets: 3,
                fetched_bytes: (both + b.bytes()) as u64,
                ..hot
            })
        );
        assert_eq!(tier.object_stats(), Some(Default::default()));
    }
}

#[test]
fn scan_respects_live_readers_reclaims_only_under_pressure_and_releases_failed_gets() {
    let store = tempdir().unwrap();
    let objects = tempdir().unwrap();
    let [(a, ma), (b, mb)] = archive_pair(store.path(), objects.path());
    let limit = a.bytes().max(b.bytes());
    let (backend, counts) = ObservedObjects::new(objects.path());
    let tier = ColdTier::start_with_shared_body_budget(backend, LIMIT, limit, limit).unwrap();
    drop(tier.open(&a, &ma).unwrap());
    let pinned = tier.open_no_admit(&a, &ma).unwrap();
    assert!(matches!(
        tier.open_no_admit(&b, &mb),
        Err(ContractError::StorageIo(_))
    ));
    assert_gets(&counts, 1, a.bytes());
    assert_matches_local(store.path(), &ma, &pinned);
    drop(pinned);

    // The hard body limit can reclaim idle A even though B is never admitted.
    let scan = tier.open_no_admit(&b, &mb).unwrap();
    assert_eq!(tier.cached_bytes(), 0);
    assert!(matches!(
        tier.open(&a, &ma),
        Err(ContractError::StorageIo(_))
    ));
    assert_gets(&counts, 2, a.bytes() + b.bytes());
    assert_eq!(
        tier.read_budget_stats(),
        Some(ColdReadBudgetStats {
            budget_bytes: limit,
            used_bytes: b.bytes(),
            rejections: 2,
        })
    );
    assert_matches_local(store.path(), &mb, &scan);
    drop(scan);
    assert_eq!(tier.read_budget_stats().unwrap().used_bytes, 0);

    // A complete directory GET can still fail whole-object verification.
    let path = objects.path().join(b.object_name());
    let mut damaged = fs::read(&path).unwrap();
    damaged[0] ^= 1;
    fs::write(path, damaged).unwrap();
    assert!(matches!(
        tier.open_no_admit(&b, &mb),
        Err(ContractError::CorruptFormat(_))
    ));
    assert_gets(&counts, 3, a.bytes() + 2 * b.bytes());
    assert_eq!(tier.read_budget_stats().unwrap().used_bytes, 0);
    assert_eq!(
        tier.cache_stats(),
        Some(ColdCacheStats {
            budget_bytes: limit,
            hot_hits: 1,
            object_gets: 3,
            fetched_bytes: (a.bytes() + b.bytes()) as u64,
            verify_failures: 1,
            evictions: 1,
            evicted_bytes: a.bytes() as u64,
            ..Default::default()
        })
    );
}
