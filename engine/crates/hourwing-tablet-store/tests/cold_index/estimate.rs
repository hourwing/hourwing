// SPDX-License-Identifier: Apache-2.0

use super::*;
use hourwing_faultfs::FaultFs;
use hourwing_tablet_store::l1_part::tiered_read::L1Window;
use hourwing_tablet_store::store_pool::cold_index::{
    estimate::{ColdL1EstimateBudget, ColdL1PartEstimate},
    window::batch::MAX_BATCH_SERIES,
};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;

const BUDGET: ColdL1EstimateBudget = ColdL1EstimateBudget {
    max_series: 2,
    query: QUERY,
    max_unique_parts: 4,
    max_unique_bytes: usize::MAX,
};

fn request(domain: ColdL1Scope, range: TimeRange) -> L1Window {
    L1Window {
        tablet_id: domain.tablet_id,
        scope_id: domain.scope_id,
        watermark: domain.watermark,
        range,
    }
}

fn grants(window: L1Window) -> BTreeMap<SeriesId, L1Window> {
    BTreeMap::from([(A, window), (B, window), (AUX, window)])
}

#[test]
fn unique_sizes_and_work_match_independent_sample_selections() {
    let _serial = MAPPINGS.lock();
    let tmp = tempfile::tempdir().unwrap();
    let pool = populate(tmp.path());
    let domain = scope(7);
    let index = pool.build_cold_l1_index(domain, BUILD).unwrap();
    let policy = grants(request(domain, CoverageManifest::ALL_TIME));
    // Two shared files at [8, 10]. At 9, AUX has no samples, but its
    // header-only selection must keep all four possible parts.
    for (ids, range, probes, references, unverified, unique) in [
        ([B, A], window(8, 10), 8, 6, 0, 4),
        ([A, AUX], window(9, 9), 8, 2, 0, 2),
        ([A, AUX], window(9, 9), 4, 6, 4, 4),
        ([AUX, A], window(9, 9), 4, 4, 4, 4),
        ([A, AUX], window(9, 9), 0, 8, 8, 4),
    ] {
        let mut budget = BUDGET;
        budget.query.max_index_blocks = probes;
        let batch = index
            .estimate_batch(&pool, &policy, &ids, request(domain, range), budget)
            .unwrap();
        assert_eq!(batch.candidates, references);
        assert_eq!(batch.unverified_candidates, unverified);
        assert_eq!(batch.parts.len(), unique);

        let mut union = BTreeSet::new();
        let mut examined = 0;
        let mut blocks = 0;
        for id in ids {
            let limit = ColdQueryBudget {
                max_index_blocks: probes - blocks,
                ..QUERY
            };
            let single = pool
                .select_cold_l1_parts(domain, id, range, Some(&index), limit)
                .unwrap();
            examined += single.examined_parts;
            blocks += single.index_blocks;
            union.extend(single.parts.iter().map(|p| p.part_id));
        }
        let expected: Vec<_> = union
            .into_iter()
            .map(|part_id| {
                let path = tmp.path().join(l1_part_filename(part_id));
                let bytes = fs::metadata(path).unwrap().len() as usize;
                ColdL1PartEstimate { part_id, bytes }
            })
            .collect();
        assert_eq!(batch.parts, expected);
        assert_eq!(
            batch.unique_bytes,
            expected.iter().map(|p| p.bytes).sum::<usize>()
        );
        assert_eq!(batch.examined_parts, examined);
        assert_eq!(batch.index_blocks, blocks);
    }
}

#[test]
fn exact_shared_limits_admit_the_union_and_one_short_rejects_the_batch() {
    let _serial = MAPPINGS.lock();
    let tmp = tempfile::tempdir().unwrap();
    let pool = populate(tmp.path());
    let index = pool.build_cold_l1_index(scope(7), BUILD).unwrap();
    let req = request(scope(7), window(8, 10));
    let policy = grants(req);
    let estimate = |budget| index.estimate_batch(&pool, &policy, &[A, B], req, budget);
    let full = estimate(BUDGET).unwrap();
    let mut exact = BUDGET;
    exact.query.max_candidates = 6;
    exact.max_unique_bytes = full.unique_bytes;
    assert_eq!(estimate(exact).unwrap(), full);
    let mut scans = exact;
    scans.query.max_examined_parts -= 1;
    let mut refs = exact;
    refs.query.max_candidates -= 1;
    let mut parts = exact;
    parts.max_unique_parts -= 1;
    let mut bytes = exact;
    bytes.max_unique_bytes -= 1;
    let mut coarse = exact;
    coarse.query.max_index_blocks = 0;
    for short in [scans, refs, parts, bytes, coarse] {
        assert_eq!(estimate(short), Err(ColdIndexError::QueryBudget));
    }
    let mut input = exact;
    input.max_series = 1;
    assert!(estimate(input).is_err());

    // The last probe can exclude AUX. Without it, the extra conservative
    // reference cannot fit the two slots already used by A.
    let narrow = request(scope(7), window(9, 9));
    let probe = |budget| index.estimate_batch(&pool, &policy, &[A, AUX], narrow, budget);
    let mut tight = BUDGET;
    tight.query.max_candidates = 2;
    assert_eq!(probe(tight).unwrap().candidates, 2);
    tight.query.max_index_blocks -= 1;
    assert_eq!(probe(tight), Err(ColdIndexError::QueryBudget));
}

#[test]
fn even_an_empty_window_checks_all_ids_grants_and_catalog_identity() {
    let _serial = MAPPINGS.lock();
    let tmp = tempfile::tempdir().unwrap();
    let mut pool = populate(tmp.path());
    let domain = scope(7);
    let index = pool.build_cold_l1_index(domain, BUILD).unwrap();
    let req = request(domain, window(i64::MAX, i64::MAX));
    let mut policy = grants(req);
    let zero = ColdL1EstimateBudget {
        max_series: usize::MAX,
        query: ColdQueryBudget {
            max_examined_parts: 0,
            max_index_blocks: 0,
            max_candidates: 0,
        },
        max_unique_parts: 0,
        max_unique_bytes: 0,
    };
    let ids = [A, B];
    let empty = index
        .estimate_batch(&pool, &policy, &ids, req, zero)
        .unwrap();
    assert!(empty.parts.is_empty());
    assert_eq!(
        (empty.unique_bytes, empty.candidates, empty.examined_parts),
        (0, 0, 0)
    );
    assert_eq!((empty.index_blocks, empty.unverified_candidates), (0, 0));
    let denied = |policy: &BTreeMap<_, _>, series: &[SeriesId]| {
        assert!(matches!(
            index.estimate_batch(&pool, policy, series, req, zero),
            Err(ColdIndexError::Storage(ContractError::InvalidArgument(_)))
        ));
    };
    denied(&policy, &[]);
    denied(&policy, &[A, A]);
    denied(&policy, &[A; MAX_BATCH_SERIES + 1]);
    policy.remove(&B);
    denied(&policy, &ids);
    policy.insert(B, request(scope(6), req.range));
    denied(&policy, &ids);
    policy.insert(B, req);
    policy.insert(FOREIGN, req);
    assert!(matches!(
        index.estimate_batch(&pool, &policy, &[A, FOREIGN], req, zero),
        Err(ColdIndexError::Storage(
            ContractError::UnknownSeriesId { .. }
        ))
    ));

    let other = tempfile::tempdir().unwrap();
    let swapped = populate(other.path());
    let stale = |pool: &Pool| {
        assert_eq!(
            index.estimate_batch(pool, &policy, &ids, req, zero),
            Err(ColdIndexError::StaleIndex)
        );
    };
    stale(&swapped);
    seal(&mut pool, TABLET, TENANT, &[], &[(A, 9)]);
    stale(&pool);
    let replaced = pool.build_cold_l1_index(domain, BUILD).unwrap();
    drop(pool);
    let reopened = open(tmp.path());
    assert_eq!(
        replaced.estimate_batch(&reopened, &policy, &ids, req, zero),
        Err(ColdIndexError::StaleIndex)
    );
}

#[test]
fn one_metadata_call_per_unique_file_and_no_prefix_on_bad_metadata() {
    let _serial = MAPPINGS.lock();
    let tmp = tempfile::tempdir().unwrap();
    drop(populate(tmp.path()));
    // Count every pool filesystem call, including opens and body reads.
    let fs = FaultFs::new(RealFs::default(), 1, vec![]).unwrap();
    let pool = PersistentTabletPool::open(
        fs.clone(),
        tmp.path(),
        Arc::new(SimClock::new(1_000_000)),
        TabletPoolConfig::default(),
    )
    .unwrap();
    let index = pool.build_cold_l1_index(scope(7), BUILD).unwrap();
    let req = request(scope(7), window(8, 10));
    let policy = grants(req);
    let estimate = || index.estimate_batch(&pool, &policy, &[A, B], req, BUDGET);
    let before = fs.call_count();
    let result = estimate().unwrap();
    assert_eq!(result.parts.len(), 4);
    assert_eq!(fs.call_count() - before, result.parts.len() as u64);
    let last = result.parts.last().unwrap();
    let path = tmp.path().join(l1_part_filename(last.part_id));
    fs::write(&path, []).unwrap();
    assert!(matches!(
        estimate(),
        Err(ColdIndexError::Storage(ContractError::CorruptFormat(_)))
    ));
    fs::remove_file(path).unwrap();
    assert!(matches!(
        estimate(),
        Err(ColdIndexError::Storage(ContractError::StorageIo(_)))
    ));
}
