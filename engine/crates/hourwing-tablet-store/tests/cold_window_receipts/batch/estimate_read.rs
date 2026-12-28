// SPDX-License-Identifier: Apache-2.0

use super::*;
use hourwing_tablet_store::store_pool::cold_index::{
    estimate::{ColdL1EstimateBudget, ColdL1PartEstimate},
    window::ColdWindowAccess,
};

// Join the archived lengths to the reopened catalog by origin. Physical IDs
// need not be consecutive.
fn expected_parts(store: &Store, seqs: &[usize]) -> Vec<ColdL1PartEstimate> {
    seqs.iter()
        .map(|&seq| ColdL1PartEstimate {
            part_id: store.catalog[seq - 1].part_id,
            bytes: store.expected[seq - 1].1,
        })
        .collect()
}

fn estimate_and_read(
    store: &mut Store,
    range: TimeRange,
    sample_seqs: &[usize],
    read_seqs: &[usize],
) -> (ObjectReads, RecoveredBatchWindow) {
    let cut = 8;
    let req = L1Window {
        range,
        ..request(cut)
    };
    let policy = grants(cut);
    let ids = &[B, A];
    let samples = store.index(cut);
    let window = store.batch_index(cut);
    let budget = ColdL1EstimateBudget {
        max_series: BATCH.batch.max_series,
        query: BATCH.batch.query,
        max_unique_parts: BATCH.batch.window.max_parts,
        max_unique_bytes: BATCH.batch.window.max_backfill_bytes,
    };
    let before = store.tier.cache_stats().unwrap();
    assert_eq!(before.budget_bytes, 0);
    let estimate = samples
        .estimate_batch(&store.pool.lock(), &policy, ids, req, budget)
        .unwrap();
    let preview = window
        .estimate_batch(&store.pool.lock(), &policy, ids, req, BATCH.batch)
        .unwrap();
    store.expect_gets(&[]);
    assert_eq!(store.tier.cache_stats().unwrap(), before);

    let read = store.batch(&window, &policy, ids, req, BATCH).unwrap();
    let after = store.tier.cache_stats().unwrap();
    let gets = std::mem::take(&mut store.calls.lock().gets);
    let (recovery, query) = gets.split_at(read.recovery.gets as usize);
    println!(
        "cut={cut} range={range:?} estimate={estimate:?} window={preview:?} GETs=0\n\
         recovery={:?} GETs={recovery:?}\nquery={:?} GETs={query:?}",
        read.recovery, read.query
    );

    assert_eq!(estimate.parts, expected_parts(store, sample_seqs));
    assert_eq!(estimate.unverified_candidates, 0);
    assert_eq!(estimate.candidates, 3); // B and A share one part, A hits another.
    let unique = ObjectReads {
        gets: estimate.parts.len() as u64,
        bytes: estimate.unique_bytes as u64,
    };
    assert_eq!(unique, store.reads(sample_seqs));

    assert_eq!(preview.parts, expected_parts(store, read_seqs));
    assert_eq!(preview.candidates, read.window.candidates);
    let access = read.window.access;
    assert_eq!(
        preview.access,
        ColdWindowAccess {
            examined_parts: access.examined_parts,
            index_blocks: access.index_blocks,
            unverified_parts: access.unverified_parts,
            exemplar_additions: access.exemplar_additions,
            ..Default::default()
        }
    );
    let per_phase = ObjectReads {
        gets: preview.parts.len() as u64,
        bytes: preview.unique_bytes as u64,
    };
    assert_eq!(per_phase, store.reads(read_seqs));
    let expected_gets: Vec<_> = read_seqs
        .iter()
        .map(|&seq| store.expected[seq - 1].clone())
        .collect();
    assert_eq!(recovery, expected_gets.as_slice());
    assert_eq!(query, expected_gets.as_slice());
    assert_eq!(read.recovery, per_phase);
    assert_eq!(read.query, per_phase);
    assert_eq!(access.backfill_bytes, preview.unique_bytes);
    // Only reader GETs enter cache stats. The backend observes both phases.
    assert_eq!(after.object_gets - before.object_gets, read.query.gets);
    assert_eq!(after.fetched_bytes - before.fetched_bytes, read.query.bytes);
    assert_eq!(read.window.series.len(), ids.len());
    (unique, read)
}

#[test]
fn shared_sample_parts_match_each_uncached_phase_once() {
    let mut store = restarted();
    // Both series hit origin 1. At origin 4 only A at -8 is in range.
    let range = TimeRange::inclusive(-1000, -8).unwrap();
    let seqs = &[1, 4];
    let (unique, read) = estimate_and_read(&mut store, range, seqs, seqs);
    assert_eq!(read.window.candidates, 3);
    assert_eq!(read.window.access.exemplar_additions, 0);
    assert_eq!(read.recovery, unique);
    assert_eq!(read.query, unique);
    assert_eq!(read.window.series[0].samples.len(), 1);
    assert_eq!(read.window.series[1].samples.len(), 2);
    assert!(read
        .window
        .series
        .iter()
        .all(|row| row.exemplars.is_empty()));
}

#[test]
fn exemplar_only_part_costs_one_extra_get_in_each_phase() {
    let mut store = restarted();
    let range = TimeRange::inclusive(0, 0).unwrap();
    let (unique, read) = estimate_and_read(&mut store, range, &[2, 7], &[2, 6, 7]);
    // Origin 2 is mixed and already paid for. Origin 6 has only exemplars
    // for both IDs, outside the sample estimate even for a single phase.
    let extra = store.reads(&[6]);
    assert_eq!(store.catalog[5].sample_count, 0);
    assert_eq!(read.window.candidates, 5);
    assert_eq!(read.window.access.exemplar_additions, 2);
    assert_eq!(read.query.gets, unique.gets + extra.gets);
    assert_eq!(read.query.bytes, unique.bytes + extra.bytes);
    for row in &read.window.series {
        assert!(row.exemplars.iter().any(|e| e.origin.tablet_seq == 6));
    }
}

#[test]
fn a_header_only_candidate_can_return_no_rows() {
    let mut store = restarted();
    let index = store.batch_index(8);
    let policy = grants(8);
    let req = L1Window {
        range: TimeRange::inclusive(-8, -8).unwrap(),
        ..request(8)
    };
    // Origin 4 spans -8 to 1. Only A has a sample at -8.
    let precise = index
        .estimate_batch(&store.pool.lock(), &policy, &[B], req, BATCH.batch)
        .unwrap();
    assert!(precise.parts.is_empty());
    let mut coarse = BATCH;
    coarse.batch.query.max_index_blocks = 0;
    let preview = index
        .estimate_batch(&store.pool.lock(), &policy, &[B], req, coarse.batch)
        .unwrap();
    assert_eq!(preview.parts, expected_parts(&store, &[4]));
    assert_eq!(preview.access.index_blocks, 0);
    assert_eq!(preview.access.unverified_parts, 1);
    store.expect_gets(&[]);
    let read = store.batch(&index, &policy, &[B], req, coarse).unwrap();
    assert_eq!(read.recovery, store.reads(&[4]));
    assert_eq!(read.query, store.reads(&[4]));
    assert!(read.window.series[0].samples.is_empty());
    assert!(read.window.series[0].exemplars.is_empty());
}

#[test]
fn estimate_charges_shared_references_and_unique_parts_separately() {
    let store = restarted();
    let index = store.batch_index(8);
    let policy = grants(8);
    let estimate =
        |limits| index.estimate_batch(&store.pool.lock(), &policy, &[B, A], request(8), limits);
    let full = estimate(BATCH.batch).unwrap();
    assert_eq!(full.parts, expected_parts(&store, UNION));
    assert_eq!(full.candidates, 9);
    let mut exact = BATCH.batch;
    exact.max_series = 2;
    exact.query.max_examined_parts = full.access.examined_parts;
    exact.query.max_index_blocks = full.access.index_blocks;
    exact.query.max_candidates = full.candidates;
    exact.window.max_parts = UNION.len();
    exact.window.max_part_bytes = full.parts.iter().map(|p| p.bytes).max().unwrap();
    exact.window.max_backfill_bytes = store.reads(UNION).bytes as usize;
    exact.window.max_selected_rows = 11;
    assert_eq!(estimate(exact).unwrap(), full);
    for case in 0..7 {
        let mut short = exact;
        match case {
            0 => short.max_series -= 1,
            1 => short.query.max_examined_parts -= 1,
            2 => short.query.max_candidates -= 1,
            3 => short.window.max_parts -= 1,
            4 => short.window.max_part_bytes -= 1,
            5 => short.window.max_backfill_bytes -= 1,
            _ => short.window.max_selected_rows -= 1,
        }
        assert!(estimate(short).is_err(), "accepted {short:?}");
    }
    store.expect_gets(&[]);
}

#[test]
fn an_empty_estimate_still_checks_every_grant_id_and_generation() {
    let store = restarted();
    let index = store.batch_index(8);
    let req = L1Window {
        range: TimeRange::inclusive(300, 400).unwrap(),
        ..request(8)
    };
    let mut limits = BATCH.batch;
    limits.query = ColdQueryBudget {
        max_examined_parts: 0,
        max_index_blocks: 0,
        max_candidates: 0,
    };
    limits.window.max_parts = 0;
    limits.window.max_backfill_bytes = 0;
    let ids = &[A, B];
    let mut policy = grants(8);
    let estimate = |store: &Store, policy: &BTreeMap<_, _>, ids: &[SeriesId]| {
        index.estimate_batch(&store.pool.lock(), policy, ids, req, limits)
    };
    let empty = estimate(&store, &policy, ids).unwrap();
    assert!(empty.parts.is_empty());
    assert_eq!((empty.candidates, empty.unique_bytes), (0, 0));
    assert_eq!(empty.access, ColdWindowAccess::default());
    assert!(estimate(&store, &policy, &[]).is_err());
    assert!(estimate(&store, &policy, &[A, A]).is_err());
    policy.remove(&B);
    assert!(estimate(&store, &policy, ids).is_err());
    for wrong in [
        request(8),
        L1Window {
            tablet_id: TabletId(2),
            ..req
        },
        L1Window {
            scope_id: OTHER,
            ..req
        },
        L1Window {
            watermark: request(7).watermark,
            ..req
        },
    ] {
        policy.insert(B, wrong);
        assert!(estimate(&store, &policy, ids).is_err());
    }
    policy.insert(B, req);
    policy.insert(FOREIGN, req);
    assert!(matches!(
        estimate(&store, &policy, &[A, FOREIGN]),
        Err(ColdWindowError::Index(ColdIndexError::Storage(
            ContractError::UnknownSeriesId { .. }
        )))
    ));
    let other = restarted();
    let stale = Err(ColdWindowError::Index(ColdIndexError::StaleIndex));
    assert_eq!(estimate(&other, &policy, ids), stale);
    reopen_in_place(&mut store.pool.lock());
    assert_eq!(estimate(&store, &policy, ids), stale);
    // Even an exemplar-only publication outside the range replaces the catalog.
    let current = store.batch_index(8);
    seal(&mut store.pool.lock(), TENANT, &[], &[], &[(A, 0, "new")]);
    assert_eq!(
        current.estimate_batch(&store.pool.lock(), &policy, ids, req, limits),
        stale
    );
    other.expect_gets(&[]);
    store.expect_gets(&[]);
}

#[test]
fn exemplar_estimate_needs_valid_metadata_but_no_body_or_object() {
    let store = restarted();
    let index = store.batch_index(8);
    let policy = grants(8);
    let estimate = || {
        index.estimate_batch(
            &store.pool.lock(),
            &policy,
            &[A, B],
            request(8),
            BATCH.batch,
        )
    };
    let full = estimate().unwrap();
    store.offline(6);
    let original = store.source(6);
    let saved = original.with_extension("saved");
    fs::rename(&original, &saved).unwrap();
    assert!(matches!(
        estimate(),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::StorageIo(_)
        )))
    ));
    fs::write(&original, []).unwrap();
    assert!(matches!(
        estimate(),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::CorruptFormat(_)
        )))
    ));
    // An invalid body of the same size cannot be distinguished by a stat.
    fs::write(&original, vec![0; store.expected[5].1]).unwrap();
    assert_eq!(estimate().unwrap(), full);
    store.expect_gets(&[]);
}
