// SPDX-License-Identifier: Apache-2.0

use super::*;
use hourwing_tablet_store::store_pool::cold_index::window::batch::{
    ColdBatchLimits, ColdBatchWindow, MAX_BATCH_SERIES,
};
use hourwing_tablet_store::SharedPoolLock;
use std::cell::Cell;
use std::mem::size_of;

const BATCH: ColdBatchLimits = ColdBatchLimits {
    max_series: 3,
    query: ColdQueryBudget {
        max_examined_parts: 48,
        max_index_blocks: 48,
        max_candidates: 27,
    },
    window: LIMITS,
};

fn observed_tier(store: &Store, cache: usize) -> ColdTier<Observed> {
    let objects = Observed {
        objects: DirectoryObjects::open(store.objects.path()).unwrap(),
        gets: store.gets.clone(),
        pool: Arc::downgrade(&store.pool),
    };
    ColdTier::start_with_cache_stats(objects, LIMITS.max_part_bytes, cache).unwrap()
}

fn archived_store() -> Store {
    let mut store = Store::new();
    // Keep every trusted original. Even part 2 must come from DirectoryObjects.
    store.local = tempdir().unwrap();
    store.tier = observed_tier(&store, 0);
    store
}

fn grants(cut: u64) -> BTreeMap<SeriesId, L1Window> {
    let all = window(cut, i64::MIN, i64::MAX);
    BTreeMap::from([(A, all), (B, all), (NEW, all)])
}

// Count snapshots of the same pool that Observed checks is unlocked at GET.
struct CountedPool<'a> {
    pool: &'a Mutex<Pool>,
    locks: Cell<usize>,
}

impl SharedPoolLock<RealFs, SimClock> for CountedPool<'_> {
    type Guard<'a>
        = parking_lot::MutexGuard<'a, Pool>
    where
        Self: 'a;

    fn lock_exclusive(&self) -> Self::Guard<'_> {
        self.locks.set(self.locks.get() + 1);
        self.pool.lock()
    }

    fn try_lock_exclusive(&self) -> Option<Self::Guard<'_>> {
        self.locks.set(self.locks.get() + 1);
        self.pool.try_lock()
    }
}

impl Store {
    fn compare_batch(
        &self,
        index: &ColdWindowIndex,
        policy: &BTreeMap<SeriesId, L1Window>,
        ids: &[SeriesId],
        request: L1Window,
        limits: ColdBatchLimits,
    ) -> ColdBatchWindow {
        let mut full =
            L1WindowReader::new(self.root.path(), &self.tier, &self.catalog, request, LIMITS)
                .unwrap()
                .query_window(request)
                .unwrap();
        let counted = CountedPool {
            pool: &self.pool,
            locks: Cell::new(0),
        };
        let batch = index
            .query_batch(&counted, policy, ids, request, self.source(), limits)
            .unwrap();
        assert_eq!(counted.locks.get(), 1);
        assert_eq!(batch.series.len(), ids.len());
        for (&id, rows) in ids.iter().zip(&batch.series) {
            assert_eq!(rows.series_id, id);
            assert_eq!(
                rows.samples,
                full.samples.series_samples.remove(&id).unwrap_or_default()
            );
            assert_eq!(
                rows.exemplars,
                full.exemplars.remove(&id).unwrap_or_default()
            );
        }
        let access = batch.access;
        assert_eq!(access.local_parts, 0);
        assert_eq!(access.touched_parts, access.archived_parts);
        assert_eq!(access.archive_bindings, access.archived_parts);
        assert_eq!(self.tier.cached_bytes(), 0);
        batch
    }
}

#[test]
fn shared_exclusive_and_exemplar_only_parts_are_fetched_once_in_catalog_order() {
    let store = archived_store();
    let index = store.index(9);
    let request = window(9, -1, 0);
    let a = store.compare(&index, A, request, QUERY);
    store.expect_gets(&[2, 5, 6, 7]);
    let b = store.compare(&index, B, request, QUERY);
    store.expect_gets(&[2, 3, 4, 5, 6]);

    // Part 7 is exclusive to A, parts 3 and 4 to B. Part 6 has no samples.
    let mut policy = grants(9);
    policy.insert(B, window(9, -1, 10));
    policy.insert(A, window(9, -10, 0));
    let batch = store.compare_batch(&index, &policy, &[B, A], request, BATCH);
    store.expect_gets(&[2, 3, 4, 5, 6, 7]);
    assert_eq!(batch.series[0].samples, b.samples);
    assert_eq!(batch.series[0].exemplars, b.exemplars);
    assert_eq!(batch.series[1].samples, a.samples);
    assert_eq!(batch.series[1].exemplars, a.exemplars);
    assert_eq!(batch.candidates, 9);
    assert_eq!(batch.access.archived_parts, 6);
    assert_eq!(
        batch.access.examined_parts,
        a.access.examined_parts + b.access.examined_parts
    );
    assert_eq!(
        batch.access.index_blocks,
        a.access.index_blocks + b.access.index_blocks
    );
    let bytes: usize = (2..=7).map(|s| store.receipt(s).bytes()).sum();
    assert_eq!(batch.access.backfill_bytes, bytes);

    let all = store.compare_batch(
        &index,
        &grants(9),
        &[NEW, B, A],
        window(9, i64::MIN, i64::MAX),
        BATCH,
    );
    assert_eq!(all.series[0].samples.len(), 1);
    store.expect_gets(&[1, 2, 3, 4, 5, 6, 7, 9]);
}

#[test]
fn ungranted_rows_never_escape_mixed_parts_and_empty_ids_keep_their_place() {
    let store = archived_store();
    let index = store.index(9);
    let mut policy = grants(9);
    policy.remove(&B);
    // B has samples and exemplars in required parts. Its exclusive parts
    // and the other tenant's part must never be needed here.
    for seq in [3, 4, 8] {
        store.offline(seq);
    }
    let read = |lo, hi| store.compare_batch(&index, &policy, &[NEW, A], window(9, lo, hi), BATCH);
    let narrow = read(0, 1);
    store.expect_gets(&[2, 5, 6, 7]);
    assert!(narrow.series[0].samples.is_empty() && narrow.series[0].exemplars.is_empty());
    assert_eq!(narrow.series[1].samples.len(), 1);
    assert_eq!(narrow.series[1].samples[0].origin.tablet_seq, 7);
    assert_eq!(narrow.series[1].exemplars.len(), 3);
    let only_trace = read(1, 1);
    store.expect_gets(&[2, 5]);
    assert!(only_trace.series[1].samples.is_empty());
    assert_eq!(only_trace.series[1].exemplars.len(), 1);
    let empty = read(3_000_000, i64::MAX);
    assert_eq!(empty.candidates, 0);
    assert_eq!(empty.access.touched_parts, 0);
    store.expect_gets(&[]);

    // Both versions of A share a page and object. The grant cannot widen
    // the exact read cut, even when NEW is visible at both cuts.
    for (cut, count) in [(9, 1), (10, 2)] {
        let result = store.compare_batch(
            &store.index(cut),
            &grants(cut),
            &[A, NEW],
            window(cut, 2_000_000, 2_000_001),
            BATCH,
        );
        assert_eq!(result.series[0].samples.len(), count);
        assert_eq!(result.series[0].samples[0].origin.tablet_seq, cut);
        assert_eq!(result.series[0].exemplars.len(), count);
        store.expect_gets(&[9]);
    }
}

fn invalid(result: Result<ColdBatchWindow, ColdWindowError>, reason: &'static str) {
    assert_eq!(
        result.unwrap_err(),
        ColdWindowError::Read(WindowQueryError::Contract(ContractError::InvalidArgument(
            reason
        )))
    );
}

#[test]
fn every_id_requires_an_independent_grant_before_any_get() {
    let store = archived_store();
    let index = store.index(9);
    let request = window(9, 0, 1);
    let read = |policy: &BTreeMap<SeriesId, L1Window>, ids: &[SeriesId], limits| {
        index.query_batch(&store.pool, policy, ids, request, store.source(), limits)
    };
    let mut policy = grants(9);
    invalid(read(&policy, &[], BATCH), "empty cold batch");
    invalid(read(&policy, &[A, B, A], BATCH), "duplicate cold batch ID");
    invalid(
        read(
            &policy,
            &[A, B],
            ColdBatchLimits {
                max_series: 1,
                ..BATCH
            },
        ),
        "cold batch series limit",
    );
    invalid(
        read(
            &policy,
            &[A; MAX_BATCH_SERIES + 1],
            ColdBatchLimits {
                max_series: usize::MAX,
                ..BATCH
            },
        ),
        "cold batch series limit",
    );
    policy.remove(&B);
    let denied = "cold batch outside series grant";
    invalid(read(&policy, &[A, B], BATCH), denied);
    for wrong in [
        L1Window {
            scope_id: OTHER,
            ..request
        },
        L1Window {
            tablet_id: TabletId(2),
            ..request
        },
        window(8, 0, 1),
        window(10, 0, 1),
        window(9, 0, 0),
        window(9, 1, 1),
    ] {
        policy.insert(B, wrong);
        invalid(read(&policy, &[A, B], BATCH), denied);
    }
    store.expect_gets(&[]);
}

#[test]
fn grants_cannot_replace_live_directory_cut_or_catalog_checks() {
    let store = archived_store();
    let index = store.index(9);
    let mut policy = grants(9);
    policy.insert(FOREIGN, window(9, 0, 1));
    let old = grants(8);
    let read = |idx: &ColdWindowIndex, grants: &BTreeMap<SeriesId, L1Window>, id, request| {
        idx.query_batch(
            &store.pool,
            grants,
            &[A, id],
            request,
            store.source(),
            BATCH,
        )
    };
    let request = window(9, 0, 1);
    for error in [
        read(&index, &policy, FOREIGN, request).unwrap_err(),
        read(&store.index(8), &old, NEW, window(8, 0, 1)).unwrap_err(),
    ] {
        assert!(matches!(
            error,
            ColdWindowError::Index(ColdIndexError::Storage(
                ContractError::UnknownSeriesId { .. }
            ))
        ));
    }
    let stale = ColdWindowError::Index(ColdIndexError::StaleIndex);
    assert_eq!(read(&index, &old, B, window(8, 0, 1)).unwrap_err(), stale);
    assert!(matches!(
        read(&index, &grants(11), B, window(11, 0, 1)),
        Err(ColdWindowError::Index(ColdIndexError::Storage(
            ContractError::ReadWatermarkNotReached { .. }
        )))
    ));
    let twin = Store::new();
    assert_eq!(twin.catalog, store.catalog);
    assert_eq!(
        read(&twin.index(9), &policy, B, request).unwrap_err(),
        stale
    );
    seal(&mut store.pool.lock(), TENANT, &[], &[], &[(A, 0, "late")]);
    assert_eq!(read(&index, &policy, B, request).unwrap_err(), stale);
    assert_eq!(
        read(&index, &policy, B, window(9, 3_000_000, i64::MAX)).unwrap_err(),
        stale
    );
    store.expect_gets(&[]);
}

#[test]
fn repeated_header_visits_probes_and_candidate_references_share_one_budget() {
    let store = archived_store();
    let index = store.index(9);
    let request = window(9, 0, 1);
    let policy = grants(9);
    let a = store.compare(&index, A, request, QUERY);
    store.expect_gets(&[2, 5, 6, 7]);
    // NEW has no samples here but all three exemplar headers survive.
    let exact = ColdQueryBudget {
        max_examined_parts: 16,
        max_candidates: 7,
        ..BATCH.query
    };
    let read = |query| {
        index.query_batch(
            &store.pool,
            &policy,
            &[A, NEW],
            request,
            store.source(),
            ColdBatchLimits { query, ..BATCH },
        )
    };
    let result = read(exact).unwrap();
    assert_eq!(result.access.examined_parts, 16);
    assert_eq!(result.candidates, 7);
    assert_eq!(result.access.archive_bindings, 4);
    store.expect_gets(&[2, 5, 6, 7]);
    // Once A uses the last probe, NEW must conservatively include every
    // overlapping sample part. It cannot silently reuse the original budget.
    let exhausted = ColdQueryBudget {
        max_index_blocks: a.access.index_blocks,
        ..exact
    };
    for short in [
        ColdQueryBudget {
            max_examined_parts: 15,
            ..exact
        },
        ColdQueryBudget {
            max_candidates: 6,
            ..exact
        },
        exhausted,
    ] {
        assert_eq!(
            read(short).unwrap_err(),
            ColdWindowError::Index(ColdIndexError::QueryBudget)
        );
    }
    store.expect_gets(&[]);
    let coarse = read(ColdQueryBudget {
        max_candidates: 10,
        ..exhausted
    })
    .unwrap();
    assert_eq!(coarse.series, result.series);
    assert_eq!(coarse.candidates, 10);
    assert_eq!(coarse.access.index_blocks, a.access.index_blocks);
    assert_eq!(coarse.access.unverified_parts, 5);
    store.expect_gets(&[2, 3, 4, 5, 6, 7]);
}

#[test]
fn reader_charges_whole_unique_parts_and_visible_payload_before_projection() {
    let store = archived_store();
    let index = store.index(9);
    let policy = grants(9);
    let request = window(9, -1, 0);
    let read = |window| {
        index.query_batch(
            &store.pool,
            &policy,
            &[A, B],
            request,
            store.source(),
            ColdBatchLimits { window, ..BATCH },
        )
    };
    // Seven visible floats before overwrites. The repeated exemplar is
    // charged twice, while out-of-window rows only consume the row limit.
    let traces = ["shared", "b", "shared", "solo", "b2"];
    let payload = 7 * size_of::<TimedSample>()
        + traces
            .iter()
            .map(|trace| {
                size_of::<TimedExemplar>()
                    + size_of::<CanonicalLabel>()
                    + "trace_id".len()
                    + trace.len()
            })
            .sum::<usize>();
    let exact = WindowLimits {
        max_parts: 6,
        max_selected_rows: 17,
        max_backfill_bytes: (2..=7).map(|s| store.receipt(s).bytes()).sum(),
        max_payload_bytes: payload,
        ..LIMITS
    };
    assert_eq!(
        read(exact).unwrap().access.backfill_bytes,
        exact.max_backfill_bytes
    );
    store.expect_gets(&[2, 3, 4, 5, 6, 7]);
    invalid(
        read(WindowLimits {
            max_parts: 5,
            ..exact
        }),
        "L1 window part limit",
    );
    invalid(
        read(WindowLimits {
            max_selected_rows: 16,
            ..exact
        }),
        "L1 window row limit",
    );
    invalid(
        read(WindowLimits {
            max_backfill_bytes: exact.max_backfill_bytes - 1,
            ..exact
        }),
        "L1 window backfill limit",
    );
    invalid(
        read(WindowLimits {
            max_part_bytes: 1,
            ..exact
        }),
        "L1 window part byte limit",
    );
    store.expect_gets(&[]);
    invalid(
        read(WindowLimits {
            max_payload_bytes: payload - 1,
            ..exact
        }),
        "L1 window payload limit",
    );
    store.expect_gets(&[2, 3, 4, 5, 6, 7]);

    // B is outside the policy and output but still contributes to the
    // ordinary reader's sample quota in the first shared part.
    let mut restricted = grants(9);
    restricted.remove(&B);
    let limits = ColdBatchLimits {
        window: WindowLimits {
            max_series_quota: 1,
            ..LIMITS
        },
        ..BATCH
    };
    assert!(matches!(
        index.query_batch(
            &store.pool,
            &restricted,
            &[A, NEW],
            request,
            store.source(),
            limits
        ),
        Err(ColdWindowError::Read(
            WindowQueryError::SeriesQuotaExceeded { .. }
        ))
    ));
    store.expect_gets(&[2]);
}

#[test]
fn all_bindings_must_match_retained_originals_before_the_first_get() {
    let store = archived_store();
    let index = store.index(9);
    let request = window(9, 0, 1);
    let policy = grants(9);
    let read = |receipts: &BTreeMap<u64, ArchivedPart>| {
        let source = ColdWindowSource {
            receipts,
            ..store.source()
        };
        index.query_batch(&store.pool, &policy, &[A, B], request, source, BATCH)
    };
    let mut receipts = store.receipts.clone();
    let last = store.catalog[6].part_id;
    receipts.remove(&last);
    invalid(read(&receipts), "unbound cold batch part");
    receipts.insert(last, store.receipt(6).clone());
    assert!(matches!(
        read(&receipts),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::CorruptFormat(_)
        )))
    ));
    let path = store.root.path().join(l1_part_filename(last));
    fs::rename(&path, path.with_extension("offline")).unwrap();
    assert!(matches!(
        read(&store.receipts),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::StorageIo(_)
        )))
    ));
    store.expect_gets(&[]);
}

#[test]
fn neither_a_local_file_nor_a_warm_cache_can_mask_an_unavailable_exemplar_object() {
    let store = archived_store();
    let index = store.index(9);
    let request = window(9, 0, 1);
    let policy = grants(9);
    let read = |source: ColdWindowSource<'_, Observed>| {
        index.query_batch(&store.pool, &policy, &[A, B], request, source, BATCH)
    };
    let cached = observed_tier(&store, LIMITS.max_part_bytes);
    let receipt = store.receipt(6);
    cached.open(receipt, &store.catalog[5]).unwrap();
    assert!(cached.cached_bytes() > 0);
    store.expect_gets(&[6]);
    store.offline(6);
    invalid(
        read(ColdWindowSource {
            tier: &cached,
            ..store.source()
        }),
        "cold batch requires verified zero cache capacity",
    );
    invalid(
        read(ColdWindowSource {
            local_root: store.root.path(),
            ..store.source()
        }),
        "cold batch requires an empty projection",
    );
    store.expect_gets(&[]);
    assert!(matches!(
        read(store.source()),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::StorageIo(_)
        )))
    ));
    store.expect_gets(&[2, 3, 4, 5, 6]);
    // Return a body of the right length under the expected name. The correct
    // retained file remains available for binding throughout both failures.
    let path = store.objects.path().join(receipt.object_name());
    let mut bytes = fs::read(path.with_extension("offline")).unwrap();
    bytes[0] ^= 1;
    fs::write(path, bytes).unwrap();
    assert!(matches!(
        read(store.source()),
        Err(ColdWindowError::Read(WindowQueryError::Contract(
            ContractError::CorruptFormat(_)
        )))
    ));
    store.expect_gets(&[2, 3, 4, 5, 6]);
}
