// SPDX-License-Identifier: Apache-2.0

use super::*;

fn backend(store: &Store) -> ReadOnly {
    ReadOnly {
        dir: DirectoryObjects::open(store.objects.path()).unwrap(),
        gets: store.gets.clone(),
    }
}

fn assert_gets(store: &Store, expected: &[&ArchivedPart]) {
    let actual = std::mem::take(&mut *store.gets.lock());
    assert_eq!(
        actual,
        expected
            .iter()
            .map(|part| (part.object_name(), part.bytes()))
            .collect::<Vec<_>>()
    );
}

fn bind<'a>(
    store: &'a Store,
    tier: &'a ColdTier<ReadOnly>,
    catalog: &'a [SingleScopePartMeta],
    receipts: &[ArchivedPart],
    grant: L1Window,
    limits: WindowLimits,
) -> L1WindowReader<'a, ReadOnly> {
    let mut reader = L1WindowReader::new(store.local.path(), tier, catalog, grant, limits).unwrap();
    for (meta, receipt) in catalog.iter().zip(receipts) {
        reader
            .allow_archive(store.source.path(), meta.part_id, receipt)
            .unwrap();
    }
    reader
}

#[test]
fn mixed_scan_preserves_hot_a_and_refetches_b_and_c() {
    let store = Store::new();
    let root = store.source.path();
    let catalog = [
        seal(
            root,
            1,
            vec![sample(1, 10, 1, 1, 10.0)],
            vec![exemplar(1, 10, 1, 1, "hot")],
        ),
        seal(
            root,
            2,
            vec![sample(1, 20, 1, 1, 20.0), sample(1, 30, 1, 2, 30.0)],
            vec![exemplar(1, 20, 1, 1, "a")],
        ),
        seal(
            root,
            3,
            vec![
                sample(1, 18, 2, 1, 218.0),
                sample(1, 20, 2, 2, 220.0),
                sample(1, 30, 1, 9, 90.0),
            ],
            vec![
                exemplar(1, 20, 2, 2, "a"),
                exemplar(1, 20, 2, 2, "b"),
                exemplar(1, 21, 2, 3, "hidden"),
            ],
        ),
        seal(
            root,
            4,
            vec![sample(2, 25, 1, 1, 25.0)],
            vec![exemplar(2, 25, 1, 1, "local")],
        ),
    ];
    let local = l1_part_filename(4);
    fs::copy(root.join(&local), store.local.path().join(&local)).unwrap();
    let receipts = catalog.each_ref().map(|meta| store.publish(root, meta));
    let [a, b, c, _] = &receipts;
    let mut sizes = [a.bytes(), b.bytes(), c.bytes()];
    sizes.sort_unstable();
    let [small, medium, capacity] = sizes;
    assert!(capacity < small + medium);
    let grant = window(10, 30, 2, 3);
    let hot = window(10, 10, 2, 2);
    let scan = window(18, 30, 2, 2);

    let fresh_tier = || {
        ColdTier::start_with_cache_stats(backend(&store), LIMITS.max_part_bytes, capacity).unwrap()
    };
    let normal = fresh_tier();
    let mut reader = bind(&store, &normal, &catalog, &receipts, grant, LIMITS);
    let warm = reader.query_window(hot).unwrap();
    let mixed = reader.query_window(scan).unwrap();
    assert_eq!(reader.query_window(hot).unwrap(), warm);
    assert_gets(&store, &[a, b, c, a]);
    let stats = normal.cache_stats().unwrap();
    let bytes = a.bytes() + b.bytes() + c.bytes();
    assert_eq!(stats.object_gets, 4);
    assert_eq!(stats.fetched_bytes, (bytes + a.bytes()) as u64);
    assert_eq!(stats.evictions, 3);

    // C contributes a late point and supersedes B at 20. Its old-epoch
    // sequence 9 and its sequence 3 exemplar are above the requested cut.
    assert_eq!(
        warm.samples.series_samples[&sid(1)],
        [sample(1, 10, 1, 1, 10.0)]
    );
    assert_eq!(mixed.local_parts, 1);
    assert_eq!(mixed.archived_parts, 2);
    assert_eq!(mixed.backfill_bytes, b.bytes() + c.bytes());
    assert_eq!(mixed.samples.touched_parts, 3);
    assert_eq!(mixed.samples.active_series_in_window, 2);
    assert_eq!(
        mixed.samples.series_samples[&sid(1)],
        [
            sample(1, 18, 2, 1, 218.0),
            sample(1, 20, 2, 2, 220.0),
            sample(1, 30, 1, 2, 30.0),
        ]
    );
    assert_eq!(
        mixed.samples.series_samples[&sid(2)],
        [sample(2, 25, 1, 1, 25.0)]
    );
    assert_eq!(
        mixed.exemplars[&sid(1)],
        [exemplar(1, 20, 1, 1, "a"), exemplar(1, 20, 2, 2, "b")]
    );
    assert_eq!(mixed.exemplars[&sid(2)], [exemplar(2, 25, 1, 1, "local")]);

    let tier = fresh_tier();
    let mut reader = bind(&store, &tier, &catalog, &receipts, grant, LIMITS);
    assert_eq!(reader.query_window(hot).unwrap(), warm);
    assert_eq!(reader.query_window_no_admit(scan).unwrap(), mixed);
    assert_eq!(reader.query_window(hot).unwrap(), warm);
    assert_gets(&store, &[a, b, c]);
    let stats = tier.cache_stats().unwrap();
    assert_eq!(stats.object_gets, 3);
    assert_eq!(stats.fetched_bytes, bytes as u64);
    assert_eq!(stats.hot_hits, 1);
    assert_eq!(stats.evictions, 0);
    assert_eq!(stats.resident_bytes, a.bytes());

    assert_eq!(reader.query_window_no_admit(hot).unwrap(), warm);
    assert_eq!(reader.query_window_no_admit(scan).unwrap(), mixed);
    assert_gets(&store, &[b, c]);
    assert_eq!(tier.cache_stats().unwrap().budget_bypasses, 0);
}

#[test]
fn scan_checks_limits_before_get_and_fails_closed_on_later_parts() {
    let store = Store::new();
    let root = store.source.path();
    let catalog = [
        seal(root, 1, vec![sample(1, 10, 1, 1, 10.0)], vec![]),
        seal(
            root,
            2,
            vec![sample(2, 20, 1, 2, 20.0)],
            vec![exemplar(2, 20, 1, 2, "b")],
        ),
    ];
    let receipts = catalog.each_ref().map(|meta| store.publish(root, meta));
    let [a, b] = &receipts;
    let capacity = a.bytes().max(b.bytes());
    let tier = ColdTier::start_with_read_budget(
        backend(&store),
        LIMITS.max_part_bytes,
        capacity,
        capacity,
    )
    .unwrap();
    let grant = window(10, 20, 1, 2);
    let reader = |limits| bind(&store, &tier, &catalog, &receipts, grant, limits);
    let pinned = tier.open(a, &catalog[0]).unwrap();
    assert_gets(&store, &[a]);
    assert!(matches!(
        reader(LIMITS).query_window_no_admit(window(10, 20, 1, 3)),
        Err(WindowQueryError::Contract(ContractError::InvalidArgument(
            "L1 window outside grant"
        )))
    ));
    // Include the hot hit in the byte limit and the exemplar in the row limit.
    for limits in [
        WindowLimits {
            max_backfill_bytes: a.bytes() + b.bytes() - 1,
            ..LIMITS
        },
        WindowLimits {
            max_selected_rows: 2,
            ..LIMITS
        },
    ] {
        assert!(matches!(
            reader(limits).query_window_no_admit(grant),
            Err(WindowQueryError::Contract(ContractError::InvalidArgument(
                _
            )))
        ));
    }
    assert_eq!(tier.cache_stats().unwrap().hot_hits, 0);
    assert!(matches!(
        reader(LIMITS).query_window_no_admit(grant),
        Err(WindowQueryError::Contract(ContractError::StorageIo(_)))
    ));
    assert_eq!(tier.read_budget_stats().unwrap().rejections, 1);
    assert_gets(&store, &[]);
    drop(pinned);

    // B can now reclaim idle A. The decoded payload only fits A.
    let small = WindowLimits {
        max_payload_bytes: std::mem::size_of::<TimedSample>(),
        ..LIMITS
    };
    assert!(matches!(
        reader(small).query_window_no_admit(grant),
        Err(WindowQueryError::Contract(ContractError::InvalidArgument(
            "L1 window payload limit"
        )))
    ));
    assert_gets(&store, &[b]);
    assert_eq!(tier.cache_stats().unwrap().evictions, 1);
    assert_eq!(tier.read_budget_stats().unwrap().used_bytes, 0);

    let path = store.objects.path().join(b.object_name());
    let mut damaged = fs::read(&path).unwrap();
    damaged[0] ^= 1;
    fs::write(path, damaged).unwrap();
    assert!(matches!(
        reader(LIMITS).query_window_no_admit(grant),
        Err(WindowQueryError::Contract(ContractError::CorruptFormat(_)))
    ));
    assert_gets(&store, &[a, b]);
    assert_eq!(tier.cache_stats().unwrap().verify_failures, 1);
    assert_eq!(tier.read_budget_stats().unwrap().used_bytes, 0);
}
