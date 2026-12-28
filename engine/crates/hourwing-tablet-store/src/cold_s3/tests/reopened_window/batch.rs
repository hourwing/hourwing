// SPDX-License-Identifier: Apache-2.0
//! End-to-end M2 product regression connecting conditional S3 archive uploads,
//! persistent `RealFs` pool reopen, two-phase batch receipt recovery, and
//! zero-cache multi-series cold reads through [`S3Objects`] and
//! [`ColdWindowIndex::query_batch_with_receipts`].
//!
//! Loopback HTTP verifies [`S3Objects`] wire requests (presigned target,
//! `If-None-Match: *` on PUT, exact `Content-Length` and payload bytes, no
//! `Authorization` or `Transfer-Encoding`, no redirects) and local product
//! behavior only; it does NOT verify cloud-side SigV4 authentication, IAM
//! policy, signing-time enforcement, TLS, or performance.

use super::super::super::S3Method::{Get, PutIfAbsent};
use super::super::super::S3Objects;
use super::super::{MARKER, PREFIX, WAIT};
use super::{
    object_key, open_pool, reopen_in_place, seal, window_req, GetReply, LoopbackS3, Pool,
    SealedPart, SetDone, WireExchange, EPOCH, FOREIGN, LIMITS, OTHER, SERIES_A, SERIES_B, TABLET,
    TENANT,
};
use crate::l1_part::cold::{ArchiveBudget, ColdTier};
use crate::l1_part::tiered_read::{L1Window, L1WindowReader, WindowLimits};
use crate::store_pool::cold_index::receipts::batch::{BatchReceiptLimits, RecoveredBatchWindow};
use crate::store_pool::cold_index::receipts::{ObjectReads, ReceiptSource};
use crate::store_pool::cold_index::window::batch::{ColdBatchLimits, ColdBatchSeries};
use crate::store_pool::cold_index::window::{ColdWindowError, ColdWindowIndex};
use crate::store_pool::cold_index::{ColdIndexError, ColdL1Scope, ColdQueryBudget};
use crate::{l1_part_filename, WindowQueryError};
use hourwing_tablet_contract::{
    CanonicalLabel, ContractError, CoverageManifest, Epoch, ReadWatermark, SampleValue,
    ScopeGroupId, ScopeId, SeriesId, SingleScopePartMeta, SlotRange, TabletId, TabletRegistration,
    TabletRole, TabletSeq, TabletStorageEngine, TimedExemplar, TimedSample,
};
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::fs;
use std::mem::size_of;
use std::sync::atomic::AtomicBool;
use std::thread;
use tempfile::{tempdir, TempDir};

const SERIES_EX: SeriesId = SeriesId(4);
const SERIES_MISS: SeriesId = SeriesId(5);
const SERIES_OTHER: SeriesId = SeriesId(6);

const BATCH_LIMITS: BatchReceiptLimits = BatchReceiptLimits {
    batch: ColdBatchLimits {
        max_series: 4,
        query: ColdQueryBudget {
            max_examined_parts: 64,
            max_index_blocks: 64,
            max_candidates: 32,
        },
        window: WindowLimits {
            max_parts: 8,
            max_part_bytes: 1 << 20,
            max_backfill_bytes: 1 << 20,
            max_selected_rows: 64,
            max_payload_bytes: 1 << 20,
            max_series_quota: 4,
        },
    },
    total: ColdQueryBudget {
        max_examined_parts: 1024,
        max_index_blocks: 1024,
        max_candidates: 512,
    },
    max_snapshot_parts: 256,
    recovery: ArchiveBudget {
        parts: 8,
        bytes: 1 << 20,
    },
};

const TARGET_PARTS: &[usize] = &[1, 2, 3, 4];
const SUBSET_PARTS: &[usize] = &[1, 4];

fn uniform_grants(req: L1Window, ids: &[SeriesId]) -> BTreeMap<SeriesId, L1Window> {
    ids.iter().map(|&id| (id, req)).collect()
}

fn exact_target_payload_bytes() -> usize {
    4 * size_of::<TimedSample>()
        + ["shared-a", "shared-b", "solo-ex", "extra-a"]
            .iter()
            .map(|trace| {
                size_of::<TimedExemplar>()
                    + size_of::<CanonicalLabel>()
                    + "trace_id".len()
                    + trace.len()
            })
            .sum::<usize>()
}

struct BatchFixture {
    root: TempDir,
    projection: TempDir,
    pool: Mutex<Pool>,
    tier: ColdTier<S3Objects>,
    peer: LoopbackS3,
    parts: Vec<SealedPart>,
    catalog: Vec<SingleScopePartMeta>,
}

impl BatchFixture {
    /// Seal eight distinct L1 parts in a real `RealFs` pool:
    /// - part 0 (seq 1): `TENANT`, early window `[100, 100]` (out-of-window unrelated),
    /// - part 1 (seq 2): `TENANT`, `[500, 500]` shared by `SERIES_A` and `SERIES_B`
    ///   (samples + exemplars),
    /// - part 2 (seq 3): `TENANT`, `[505, 505]` exclusive to `SERIES_A` (sample only),
    /// - part 3 (seq 4): `TENANT`, `[505, 505]` exclusive to `SERIES_B` (sample only),
    /// - part 4 (seq 5): `TENANT`, `[500, 505]` exemplar-only (`sample_count == 0`,
    ///   exemplars for `SERIES_EX` and `SERIES_A`),
    /// - part 5 (seq 6): `TENANT`, `[500, 500]` unrelated same-tenant `SERIES_OTHER`,
    /// - part 6 (seq 7): `OTHER` tenant, `[500, 500]` foreign `FOREIGN`,
    /// - part 7 (seq 8): `TENANT`, `[500, 500]` beyond cut 7 (unrelated future write).
    ///
    /// Archive all eight parts over `S3Objects` conditional PUT + verify GET,
    /// drop the original pool, tier, and receipts, then reopen from disk with
    /// an independent empty projection and a stats-enabled zero-cache `ColdTier`.
    fn archived_and_reopened() -> (Self, Vec<WireExchange>) {
        let root = tempdir().unwrap();
        let projection = tempdir().unwrap();
        let mut peer = LoopbackS3::bind();

        let (parts, archive_exchanges) = {
            let mut pool = open_pool(root.path());
            let group = ScopeGroupId::SHARED;
            let slots = SlotRange::new(0, 127).unwrap();
            pool.register_tablet(TabletRegistration::standard(
                group,
                TABLET,
                slots,
                EPOCH,
                TabletRole::Secondary,
                CoverageManifest::new_full(group, TABLET, slots, EPOCH),
            ))
            .unwrap();

            // Part 0 (seq 1): early window [100, 100], registers all TENANT IDs.
            seal(
                &mut pool,
                TENANT,
                &[SERIES_A, SERIES_B, SERIES_EX, SERIES_MISS, SERIES_OTHER],
                &[
                    (SERIES_A, 100, 1.0),
                    (SERIES_B, 100, 10.0),
                    (SERIES_MISS, 100, 50.0),
                ],
                &[(SERIES_A, 100, "early-a")],
            );
            // Part 1 (seq 2): shared block [500, 500], SERIES_A + SERIES_B samples & exemplars.
            seal(
                &mut pool,
                TENANT,
                &[],
                &[(SERIES_A, 500, 2.0), (SERIES_B, 500, 20.0)],
                &[(SERIES_A, 500, "shared-a"), (SERIES_B, 500, "shared-b")],
            );
            // Part 2 (seq 3): exclusive block [505, 505], SERIES_A sample only.
            seal(&mut pool, TENANT, &[], &[(SERIES_A, 505, 3.0)], &[]);
            // Part 3 (seq 4): exclusive block [505, 505], SERIES_B sample only.
            seal(&mut pool, TENANT, &[], &[(SERIES_B, 505, 30.0)], &[]);
            // Part 4 (seq 5): exemplar-only block [500, 505], SERIES_EX + SERIES_A exemplars.
            seal(
                &mut pool,
                TENANT,
                &[],
                &[],
                &[(SERIES_EX, 500, "solo-ex"), (SERIES_A, 505, "extra-a")],
            );
            // Part 5 (seq 6): unrelated same-tenant block [500, 500], SERIES_OTHER only.
            seal(&mut pool, TENANT, &[], &[(SERIES_OTHER, 500, 60.0)], &[]);
            // Part 6 (seq 7): foreign tenant block [500, 500], FOREIGN.
            seal(
                &mut pool,
                OTHER,
                &[FOREIGN],
                &[(FOREIGN, 500, 70.0)],
                &[(FOREIGN, 500, "foreign")],
            );
            // Part 7 (seq 8): beyond cut 7 [500, 500], TENANT future writes.
            seal(
                &mut pool,
                TENANT,
                &[],
                &[(SERIES_A, 500, 99.0), (SERIES_B, 500, 99.0)],
                &[(SERIES_EX, 500, "future-ex")],
            );

            let catalog = pool.l1_parts(TABLET).unwrap();
            assert_eq!(catalog.len(), 8);
            assert!(catalog.windows(2).all(|w| w[0].part_id < w[1].part_id));
            for (i, meta) in catalog.iter().enumerate() {
                assert_eq!(meta.min_origin.tablet_seq, i as u64 + 1);
            }
            assert_eq!(catalog[4].sample_count, 0);
            assert_eq!(catalog[4].exemplar_count, 2);

            let archive_tier = ColdTier::start(
                peer.client(WAIT),
                BATCH_LIMITS.batch.window.max_part_bytes,
                0,
            )
            .unwrap();
            let mut sealed = Vec::with_capacity(catalog.len());
            for meta in catalog {
                let bytes = fs::read(root.path().join(l1_part_filename(meta.part_id))).unwrap();
                let key = object_key(&meta, &bytes);
                let receipt_rx = archive_tier.try_archive(root.path(), meta.clone()).unwrap();
                peer.handle_put(&key, &bytes);
                peer.handle_get(&key, GetReply::Stored, None);
                let receipt = receipt_rx.recv_timeout(WAIT).unwrap().unwrap();
                assert_eq!(format!("{PREFIX}/{}", receipt.object_name()), key);
                assert_eq!(receipt.bytes(), bytes.len());
                sealed.push(SealedPart { meta, bytes, key });
            }
            peer.idle();
            assert_eq!(archive_tier.cached_bytes(), 0);
            let exchanges = peer.exchanges().to_vec();
            // Drop archive_tier, receipts, and pool so nothing crosses reopen.
            (sealed, exchanges)
        };

        peer.clear_exchanges();
        let pool = Mutex::new(open_pool(root.path()));
        let catalog = pool.lock().l1_parts(TABLET).unwrap();
        assert_eq!(catalog.len(), parts.len());
        for (live, sealed) in catalog.iter().zip(&parts) {
            assert_eq!(live, &sealed.meta);
        }
        let tier = ColdTier::start_with_cache_stats(
            peer.client(WAIT),
            BATCH_LIMITS.batch.window.max_part_bytes,
            0,
        )
        .unwrap();

        let fixture = Self {
            root,
            projection,
            pool,
            tier,
            peer,
            parts,
            catalog,
        };
        fixture.assert_originals_intact();
        (fixture, archive_exchanges)
    }

    fn window_index(&self, scope_id: ScopeId, cut: u64) -> ColdWindowIndex {
        let scope = ColdL1Scope {
            tablet_id: TABLET,
            scope_id,
            watermark: ReadWatermark::new(EPOCH, TabletSeq(cut)),
        };
        self.pool
            .lock()
            .build_cold_window_index(scope, LIMITS.index)
            .unwrap()
    }

    fn local_truth(&self, req: L1Window, ids: &[SeriesId]) -> Vec<ColdBatchSeries> {
        let mut reader = L1WindowReader::new(
            self.root.path(),
            &self.tier,
            &self.catalog,
            req,
            BATCH_LIMITS.batch.window,
        )
        .unwrap();
        let mut outcome = reader.query_window(req).unwrap();
        assert_eq!(outcome.archived_parts, 0);
        assert_eq!(outcome.backfill_bytes, 0);
        ids.iter()
            .map(|&series_id| ColdBatchSeries {
                series_id,
                samples: outcome
                    .samples
                    .series_samples
                    .remove(&series_id)
                    .unwrap_or_default(),
                exemplars: outcome.exemplars.remove(&series_id).unwrap_or_default(),
            })
            .collect()
    }

    fn expected_wire(&self, part_indices: &[usize]) -> Vec<WireExchange> {
        part_indices
            .iter()
            .map(|&i| WireExchange {
                method: Get,
                key: self.parts[i].key.clone(),
                status: 200,
                body_bytes: self.parts[i].bytes.len(),
            })
            .collect()
    }

    fn expected_bytes(&self, part_indices: &[usize]) -> usize {
        part_indices
            .iter()
            .map(|&i| self.parts[i].bytes.len())
            .sum()
    }

    fn query_scripted(
        &mut self,
        index: &ColdWindowIndex,
        grants: &BTreeMap<SeriesId, L1Window>,
        series: &[SeriesId],
        req: L1Window,
        limits: BatchReceiptLimits,
        script: &[(&str, GetReply<'_>)],
    ) -> Result<RecoveredBatchWindow, ColdWindowError> {
        let done = AtomicBool::new(false);
        let pool = &self.pool;
        let projection = self.projection.path();
        let tier = &mut self.tier;
        let peer = &mut self.peer;
        thread::scope(|scope| {
            let handle = scope.spawn(|| {
                let _guard = SetDone(&done);
                index.query_batch_with_receipts(
                    pool,
                    grants,
                    series,
                    req,
                    ReceiptSource {
                        local_root: projection,
                        tier,
                    },
                    limits,
                )
            });
            for &(key, reply) in script {
                peer.handle_get(key, reply, Some(&done));
            }
            handle.join().unwrap()
        })
    }

    fn query_stored_two_phase(
        &mut self,
        index: &ColdWindowIndex,
        grants: &BTreeMap<SeriesId, L1Window>,
        series: &[SeriesId],
        req: L1Window,
        limits: BatchReceiptLimits,
        expected_parts: &[usize],
    ) -> RecoveredBatchWindow {
        let keys: Vec<String> = expected_parts
            .iter()
            .map(|&i| self.parts[i].key.clone())
            .collect();
        let script: Vec<(&str, GetReply<'_>)> = keys
            .iter()
            .chain(keys.iter())
            .map(|key| (key.as_str(), GetReply::Stored))
            .collect();
        self.query_scripted(index, grants, series, req, limits, &script)
            .unwrap()
    }

    fn assert_originals_intact(&self) {
        for part in &self.parts {
            let path = self.root.path().join(l1_part_filename(part.meta.part_id));
            assert_eq!(fs::read(path).unwrap(), part.bytes);
        }
        assert_eq!(fs::read_dir(self.projection.path()).unwrap().count(), 0);
    }
}

#[test]
fn s3_reopened_batch_recovers_and_reads_shared_exclusive_exemplar_and_miss_once_per_phase() {
    let (mut f, archive_exchanges) = BatchFixture::archived_and_reopened();
    let total_part_bytes: usize = f.parts.iter().map(|p| p.bytes.len()).sum();
    let put_exchanges: Vec<_> = archive_exchanges
        .iter()
        .filter(|e| e.method == PutIfAbsent)
        .collect();
    let archive_get_exchanges: Vec<_> = archive_exchanges
        .iter()
        .filter(|e| e.method == Get)
        .collect();
    assert_eq!(put_exchanges.len(), 8);
    assert_eq!(archive_get_exchanges.len(), 8);
    assert!(put_exchanges.iter().all(|e| e.status == 200));
    assert!(archive_get_exchanges.iter().all(|e| e.status == 200));
    assert_eq!(
        put_exchanges.iter().map(|e| e.body_bytes).sum::<usize>(),
        total_part_bytes
    );
    assert_eq!(
        archive_get_exchanges
            .iter()
            .map(|e| e.body_bytes)
            .sum::<usize>(),
        total_part_bytes
    );

    let index = f.window_index(TENANT, 7);
    let req = window_req(TABLET, TENANT, 450, 550, 7);
    let ids = &[SERIES_B, SERIES_A, SERIES_EX, SERIES_MISS];
    let grants = BTreeMap::from([
        (SERIES_B, window_req(TABLET, TENANT, 400, 600, 7)),
        (SERIES_A, window_req(TABLET, TENANT, 450, 550, 7)),
        (SERIES_EX, window_req(TABLET, TENANT, 0, 1000, 7)),
        (SERIES_MISS, window_req(TABLET, TENANT, 450, 600, 7)),
    ]);

    let truth = f.local_truth(req, ids);
    f.peer.idle();

    let expected_phase = f.expected_wire(TARGET_PARTS);
    let expected_bytes = f.expected_bytes(TARGET_PARTS);
    let before = f.tier.cache_stats().unwrap();

    let result = f.query_stored_two_phase(&index, &grants, ids, req, BATCH_LIMITS, TARGET_PARTS);
    f.peer.idle();

    // Cross-check wire observations per phase against the independent expected
    // object set: parts 1..=4 fetched once in recovery and once in query;
    // unrelated parts 0, 5, 6, 7 never requested; zero PUTs after reopen.
    let exchanges = f.peer.exchanges();
    assert_eq!(exchanges.len(), TARGET_PARTS.len() * 2);
    let (recovery_wire, query_wire) = exchanges.split_at(TARGET_PARTS.len());
    assert_eq!(recovery_wire, expected_phase.as_slice());
    assert_eq!(query_wire, expected_phase.as_slice());
    assert_eq!(
        recovery_wire.iter().map(|e| e.body_bytes).sum::<usize>(),
        expected_bytes
    );
    assert_eq!(
        query_wire.iter().map(|e| e.body_bytes).sum::<usize>(),
        expected_bytes
    );

    let expected_reads = ObjectReads {
        gets: TARGET_PARTS.len() as u64,
        bytes: expected_bytes as u64,
    };
    assert_eq!(result.recovery, expected_reads);
    assert_eq!(result.query, expected_reads);
    assert_eq!(result.window.candidates, 10);
    assert_eq!(result.window.access.exemplar_additions, 6);
    assert_eq!(result.window.access.unverified_parts, 0);
    assert_eq!(result.window.access.local_parts, 0);
    assert_eq!(result.window.access.archived_parts, TARGET_PARTS.len());
    assert_eq!(result.window.access.archive_bindings, TARGET_PARTS.len());
    assert_eq!(result.window.access.touched_parts, TARGET_PARTS.len());
    assert_eq!(result.window.access.backfill_bytes, expected_bytes);

    let reserved = 3 + 2 * TARGET_PARTS.len();
    assert_eq!(result.work.selections, reserved);
    assert_eq!(
        result.work.snapshot_parts,
        2 * TARGET_PARTS.len() * f.catalog.len()
    );
    assert_eq!(result.work.candidates, reserved * result.window.candidates);
    assert_eq!(
        result.work.examined_parts,
        reserved * result.window.access.examined_parts
    );
    assert_eq!(
        result.work.index_blocks,
        reserved * result.window.access.index_blocks
    );

    let after = f.tier.cache_stats().unwrap();
    assert_eq!(after.budget_bytes, 0);
    assert_eq!(after.resident_bytes, 0);
    assert_eq!(after.resident_parts, 0);
    assert_eq!(after.hot_hits, 0);
    assert_eq!(after.shared_fill_hits, 0);
    assert_eq!(after.object_gets - before.object_gets, expected_reads.gets);
    assert_eq!(
        after.fetched_bytes - before.fetched_bytes,
        expected_reads.bytes
    );
    assert_eq!(
        after.budget_bypasses - before.budget_bypasses,
        expected_reads.gets
    );
    assert_eq!(
        after.bypassed_bytes - before.bypassed_bytes,
        expected_reads.bytes
    );
    assert_eq!(after.get_failures, 0);
    assert_eq!(after.verify_failures, 0);

    // Point-by-point check against local originals plus explicit role checks
    // for shared + exclusive + exemplar-only + no-hit series in request order.
    assert_eq!(result.window.series, truth);
    assert_eq!(result.window.series[0].series_id, SERIES_B);
    assert_eq!(
        result.window.series[0]
            .samples
            .iter()
            .map(|s| (s.timestamp_ms, s.value.clone()))
            .collect::<Vec<_>>(),
        [
            (500, SampleValue::Float(20.0)),
            (505, SampleValue::Float(30.0))
        ]
    );
    assert_eq!(
        result.window.series[0]
            .exemplars
            .iter()
            .map(|ex| (ex.timestamp_ms, ex.labels[0].value.as_str()))
            .collect::<Vec<_>>(),
        [(500, "shared-b")]
    );

    assert_eq!(result.window.series[1].series_id, SERIES_A);
    assert_eq!(
        result.window.series[1]
            .samples
            .iter()
            .map(|s| (s.timestamp_ms, s.value.clone()))
            .collect::<Vec<_>>(),
        [
            (500, SampleValue::Float(2.0)),
            (505, SampleValue::Float(3.0))
        ]
    );
    assert_eq!(
        result.window.series[1]
            .exemplars
            .iter()
            .map(|ex| (ex.timestamp_ms, ex.labels[0].value.as_str()))
            .collect::<Vec<_>>(),
        [(500, "shared-a"), (505, "extra-a")]
    );

    assert_eq!(result.window.series[2].series_id, SERIES_EX);
    assert!(result.window.series[2].samples.is_empty());
    assert_eq!(
        result.window.series[2]
            .exemplars
            .iter()
            .map(|ex| (ex.timestamp_ms, ex.labels[0].value.as_str()))
            .collect::<Vec<_>>(),
        [(500, "solo-ex")]
    );

    assert_eq!(result.window.series[3].series_id, SERIES_MISS);
    assert!(result.window.series[3].samples.is_empty());
    assert!(result.window.series[3].exemplars.is_empty());

    // A second request on the same zero-cache tier still performs both full
    // GET phases and never reuses receipts or caches bytes.
    f.peer.clear_exchanges();
    let repeat = f.query_stored_two_phase(&index, &grants, ids, req, BATCH_LIMITS, TARGET_PARTS);
    f.peer.idle();
    assert_eq!(repeat, result);
    let (r2, q2) = f.peer.exchanges().split_at(TARGET_PARTS.len());
    assert_eq!(r2, expected_phase.as_slice());
    assert_eq!(q2, expected_phase.as_slice());
    assert_eq!(f.tier.cached_bytes(), 0);

    // Subset batch of only exemplar-only + no-hit IDs skips exclusive sample
    // parts 2 and 3, fetches only exemplar-bearing parts 1 and 4 once per
    // phase, and leaks zero unrequested SERIES_A/SERIES_B rows.
    f.peer.clear_exchanges();
    let subset_ids = &[SERIES_EX, SERIES_MISS];
    let subset_grants = uniform_grants(req, subset_ids);
    let subset_truth = f.local_truth(req, subset_ids);
    let subset_wire = f.expected_wire(SUBSET_PARTS);
    let subset_bytes = f.expected_bytes(SUBSET_PARTS);
    let subset = f.query_stored_two_phase(
        &index,
        &subset_grants,
        subset_ids,
        req,
        BATCH_LIMITS,
        SUBSET_PARTS,
    );
    f.peer.idle();
    let (sr, sq) = f.peer.exchanges().split_at(SUBSET_PARTS.len());
    assert_eq!(sr, subset_wire.as_slice());
    assert_eq!(sq, subset_wire.as_slice());
    assert_eq!(
        subset.recovery,
        ObjectReads {
            gets: SUBSET_PARTS.len() as u64,
            bytes: subset_bytes as u64,
        }
    );
    assert_eq!(subset.query, subset.recovery);
    assert_eq!(subset.window.series, subset_truth);
    assert!(subset.window.series[0].samples.is_empty());
    assert_eq!(subset.window.series[0].exemplars.len(), 1);
    assert!(subset.window.series[1].samples.is_empty());
    assert!(subset.window.series[1].exemplars.is_empty());

    // Authorized empty window returns empty entries in request order with zero
    // S3 requests.
    f.peer.clear_exchanges();
    let empty_req = window_req(TABLET, TENANT, 2000, 3000, 7);
    let empty_grants = uniform_grants(empty_req, ids);
    let mut empty_limits = BATCH_LIMITS;
    empty_limits.recovery = ArchiveBudget::default();
    empty_limits.max_snapshot_parts = 0;
    let empty = f
        .query_scripted(&index, &empty_grants, ids, empty_req, empty_limits, &[])
        .unwrap();
    f.peer.idle();
    assert!(f.peer.exchanges().is_empty());
    assert_eq!(empty.recovery, ObjectReads::default());
    assert_eq!(empty.query, ObjectReads::default());
    assert_eq!(empty.work.selections, 3);
    assert_eq!(empty.work.snapshot_parts, 0);
    assert_eq!(empty.window.access.touched_parts, 0);
    assert_eq!(empty.window.series.len(), ids.len());
    for (entry, &id) in empty.window.series.iter().zip(ids) {
        assert_eq!(entry.series_id, id);
        assert!(entry.samples.is_empty());
        assert!(entry.exemplars.is_empty());
    }

    f.assert_originals_intact();
}

#[test]
fn s3_reopened_batch_enforces_exact_and_cumulative_budgets_across_both_phases() {
    let (mut f, _) = BatchFixture::archived_and_reopened();
    let index = f.window_index(TENANT, 7);
    let req = window_req(TABLET, TENANT, 450, 550, 7);
    let ids = &[SERIES_B, SERIES_A, SERIES_EX, SERIES_MISS];
    let grants = uniform_grants(req, ids);

    let baseline = f.query_stored_two_phase(&index, &grants, ids, req, BATCH_LIMITS, TARGET_PARTS);
    f.peer.idle();

    let work = baseline.work;
    let mut exact = BATCH_LIMITS;
    exact.batch.max_series = ids.len();
    exact.batch.query = ColdQueryBudget {
        max_examined_parts: baseline.window.access.examined_parts,
        max_index_blocks: baseline.window.access.index_blocks,
        max_candidates: baseline.window.candidates,
    };
    exact.total = ColdQueryBudget {
        max_examined_parts: work.examined_parts,
        max_index_blocks: work.index_blocks,
        max_candidates: work.candidates,
    };
    exact.max_snapshot_parts = work.snapshot_parts;
    exact.recovery = ArchiveBudget {
        parts: TARGET_PARTS.len(),
        bytes: baseline.recovery.bytes as usize,
    };
    exact.batch.window.max_parts = TARGET_PARTS.len();
    exact.batch.window.max_backfill_bytes = baseline.query.bytes as usize;
    exact.batch.window.max_selected_rows = 8;
    exact.batch.window.max_payload_bytes = exact_target_payload_bytes();
    exact.batch.window.max_series_quota = 2;

    f.peer.clear_exchanges();
    let matched = f.query_stored_two_phase(&index, &grants, ids, req, exact, TARGET_PARTS);
    f.peer.idle();
    assert_eq!(matched, baseline);
    assert_eq!(f.peer.exchanges().len(), TARGET_PARTS.len() * 2);

    // Every cumulative and admission budget rejects one below exact before the
    // first S3 GET is issued.
    let stats_before_refusals = f.tier.cache_stats().unwrap();
    for case in 0..13 {
        f.peer.clear_exchanges();
        let mut short = exact;
        match case {
            0 => short.total.max_examined_parts -= 1,
            1 => short.total.max_index_blocks -= 1,
            2 => short.total.max_candidates -= 1,
            3 => short.max_snapshot_parts -= 1,
            4 => short.recovery.parts -= 1,
            5 => short.recovery.bytes -= 1,
            6 => short.batch.query.max_examined_parts -= 1,
            7 => short.batch.query.max_candidates -= 1,
            8 => short.batch.window.max_parts -= 1,
            9 => short.batch.window.max_backfill_bytes -= 1,
            10 => short.batch.window.max_selected_rows -= 1,
            11 => short.batch.window.max_part_bytes = 1,
            _ => short.batch.max_series -= 1,
        }
        let err = f
            .query_scripted(&index, &grants, ids, req, short, &[])
            .expect_err("one-short budget must reject the whole batch");
        f.peer.idle();
        assert!(f.peer.exchanges().is_empty(), "case {case} issued S3 I/O");
        match case {
            0..=8 => assert_eq!(
                err,
                ColdWindowError::Index(ColdIndexError::QueryBudget),
                "case {case}"
            ),
            9 => assert_eq!(
                err,
                ColdWindowError::Read(WindowQueryError::Contract(ContractError::InvalidArgument(
                    "L1 window backfill limit"
                ))),
                "case {case}"
            ),
            10 => assert_eq!(
                err,
                ColdWindowError::Read(WindowQueryError::Contract(ContractError::InvalidArgument(
                    "L1 window row limit"
                ))),
                "case {case}"
            ),
            11 => assert_eq!(
                err,
                ColdWindowError::Read(WindowQueryError::Contract(ContractError::InvalidArgument(
                    "L1 window part byte limit"
                ))),
                "case {case}"
            ),
            _ => assert_eq!(
                err,
                ColdWindowError::Read(WindowQueryError::Contract(ContractError::InvalidArgument(
                    "cold batch series limit"
                ))),
                "case {case}"
            ),
        }
    }
    assert_eq!(f.tier.cache_stats().unwrap(), stats_before_refusals);

    // Read-phase payload limit (1 byte short) rejects the whole batch on the
    // final exemplar-only part without delivering a partial result.
    f.peer.clear_exchanges();
    let mut short_payload = exact;
    short_payload.batch.window.max_payload_bytes -= 1;
    let expected_phase = f.expected_wire(TARGET_PARTS);
    let keys: Vec<String> = TARGET_PARTS
        .iter()
        .map(|&i| f.parts[i].key.clone())
        .collect();
    let two_phase_script: Vec<(&str, GetReply<'_>)> = keys
        .iter()
        .chain(keys.iter())
        .map(|key| (key.as_str(), GetReply::Stored))
        .collect();
    let err = f
        .query_scripted(&index, &grants, ids, req, short_payload, &two_phase_script)
        .unwrap_err();
    f.peer.idle();
    assert_eq!(
        err,
        ColdWindowError::Read(WindowQueryError::Contract(ContractError::InvalidArgument(
            "L1 window payload limit"
        )))
    );
    let (pr, pq) = f.peer.exchanges().split_at(TARGET_PARTS.len());
    assert_eq!(pr, expected_phase.as_slice());
    assert_eq!(pq, expected_phase.as_slice());

    // Series quota = 1 aborts immediately after the first query-phase GET on
    // shared part 1 (which carries both SERIES_A and SERIES_B samples), never
    // fetching parts 2..=4 in the query phase.
    f.peer.clear_exchanges();
    let mut short_quota = exact;
    short_quota.batch.window.max_series_quota = 1;
    let quota_script = [
        (keys[0].as_str(), GetReply::Stored),
        (keys[1].as_str(), GetReply::Stored),
        (keys[2].as_str(), GetReply::Stored),
        (keys[3].as_str(), GetReply::Stored),
        (keys[0].as_str(), GetReply::Stored),
    ];
    let err = f
        .query_scripted(&index, &grants, ids, req, short_quota, &quota_script)
        .unwrap_err();
    f.peer.idle();
    assert!(matches!(
        err,
        ColdWindowError::Read(WindowQueryError::SeriesQuotaExceeded { .. })
    ));
    let mut expected_quota_wire = expected_phase.clone();
    expected_quota_wire.push(expected_phase[0].clone());
    assert_eq!(f.peer.exchanges(), expected_quota_wire.as_slice());

    f.assert_originals_intact();
}

#[test]
fn s3_reopened_batch_rejects_recovery_and_readback_corruption_or_missing_without_local_fallback() {
    let (mut f, _) = BatchFixture::archived_and_reopened();
    let index = f.window_index(TENANT, 7);
    let req = window_req(TABLET, TENANT, 450, 550, 7);
    let ids = &[SERIES_B, SERIES_A, SERIES_EX, SERIES_MISS];
    let grants = uniform_grants(req, ids);

    let key1 = f.parts[1].key.clone();
    let key2 = f.parts[2].key.clone();
    let key3 = f.parts[3].key.clone();
    let key4 = f.parts[4].key.clone();
    let len1 = f.parts[1].bytes.len();
    let len2 = f.parts[2].bytes.len();
    let len3 = f.parts[3].bytes.len();
    let len4 = f.parts[4].bytes.len();

    // 1) Recovery-phase corruption on exemplar-only part 4 aborts before any
    // query-phase GET and never falls back to the intact local original.
    let mut corrupt4 = f.parts[4].bytes.clone();
    corrupt4[0] ^= 1;
    let err = f
        .query_scripted(
            &index,
            &grants,
            ids,
            req,
            BATCH_LIMITS,
            &[
                (&key1, GetReply::Stored),
                (&key2, GetReply::Stored),
                (&key3, GetReply::Stored),
                (&key4, GetReply::Raw200(&corrupt4)),
            ],
        )
        .unwrap_err();
    f.peer.idle();
    assert!(matches!(
        err,
        ColdWindowError::Read(WindowQueryError::Contract(ContractError::CorruptFormat(_)))
    ));
    assert_eq!(f.peer.exchanges(), f.expected_wire(TARGET_PARTS).as_slice());
    let stats = f.tier.cache_stats().unwrap();
    assert_eq!(stats.object_gets, 0);
    assert_eq!(stats.fetched_bytes, 0);
    assert_eq!(stats.get_failures, 0);
    assert_eq!(stats.verify_failures, 0);

    // 2) Recovery-phase truncated body on shared part 1 aborts immediately.
    f.peer.clear_exchanges();
    let short1 = f.parts[1].bytes[1..].to_vec();
    let err = f
        .query_scripted(
            &index,
            &grants,
            ids,
            req,
            BATCH_LIMITS,
            &[(&key1, GetReply::Raw200(&short1))],
        )
        .unwrap_err();
    f.peer.idle();
    assert!(matches!(
        err,
        ColdWindowError::Read(WindowQueryError::Contract(ContractError::CorruptFormat(_)))
    ));
    assert_eq!(
        f.peer.exchanges(),
        &[WireExchange {
            method: Get,
            key: key1.clone(),
            status: 200,
            body_bytes: short1.len(),
        }]
    );

    // 3) Recovery-phase HTTP 404 on exclusive part 3 surfaces HTTP 404 without
    // leaking response markers or falling back to local originals.
    f.peer.clear_exchanges();
    let err = f
        .query_scripted(
            &index,
            &grants,
            ids,
            req,
            BATCH_LIMITS,
            &[
                (&key1, GetReply::Stored),
                (&key2, GetReply::Stored),
                (&key3, GetReply::Status(404, MARKER.as_bytes())),
            ],
        )
        .unwrap_err();
    f.peer.idle();
    match err {
        ColdWindowError::Read(WindowQueryError::Contract(ContractError::StorageIo(msg))) => {
            assert!(msg.contains("HTTP status 404"), "unexpected error: {msg}");
            assert!(!msg.contains(MARKER), "error leaked response marker: {msg}");
        }
        other => panic!("expected StorageIo HTTP 404, got {other:?}"),
    }
    assert_eq!(
        f.peer.exchanges(),
        &[
            WireExchange {
                method: Get,
                key: key1.clone(),
                status: 200,
                body_bytes: len1,
            },
            WireExchange {
                method: Get,
                key: key2.clone(),
                status: 200,
                body_bytes: len2,
            },
            WireExchange {
                method: Get,
                key: key3.clone(),
                status: 404,
                body_bytes: MARKER.len(),
            },
        ]
    );
    assert_eq!(f.tier.cache_stats().unwrap().object_gets, 0);

    // 4) Post-recovery query-phase HTTP 503 on the final exemplar-only part 4
    // fails the whole batch (no partial sample results for SERIES_A/SERIES_B).
    f.peer.clear_exchanges();
    let err = f
        .query_scripted(
            &index,
            &grants,
            ids,
            req,
            BATCH_LIMITS,
            &[
                (&key1, GetReply::Stored),
                (&key2, GetReply::Stored),
                (&key3, GetReply::Stored),
                (&key4, GetReply::Stored),
                (&key1, GetReply::Stored),
                (&key2, GetReply::Stored),
                (&key3, GetReply::Stored),
                (&key4, GetReply::Status(503, MARKER.as_bytes())),
            ],
        )
        .unwrap_err();
    f.peer.idle();
    match err {
        ColdWindowError::Read(WindowQueryError::Contract(ContractError::StorageIo(msg))) => {
            assert!(msg.contains("HTTP status 503"), "unexpected error: {msg}");
            assert!(!msg.contains(MARKER), "error leaked response marker: {msg}");
        }
        other => panic!("expected StorageIo HTTP 503, got {other:?}"),
    }
    assert_eq!(
        f.peer.exchanges(),
        &[
            WireExchange {
                method: Get,
                key: key1.clone(),
                status: 200,
                body_bytes: len1,
            },
            WireExchange {
                method: Get,
                key: key2.clone(),
                status: 200,
                body_bytes: len2,
            },
            WireExchange {
                method: Get,
                key: key3.clone(),
                status: 200,
                body_bytes: len3,
            },
            WireExchange {
                method: Get,
                key: key4.clone(),
                status: 200,
                body_bytes: len4,
            },
            WireExchange {
                method: Get,
                key: key1.clone(),
                status: 200,
                body_bytes: len1,
            },
            WireExchange {
                method: Get,
                key: key2.clone(),
                status: 200,
                body_bytes: len2,
            },
            WireExchange {
                method: Get,
                key: key3.clone(),
                status: 200,
                body_bytes: len3,
            },
            WireExchange {
                method: Get,
                key: key4.clone(),
                status: 503,
                body_bytes: MARKER.len(),
            },
        ]
    );
    let stats = f.tier.cache_stats().unwrap();
    assert_eq!(stats.object_gets, 4);
    assert_eq!(stats.fetched_bytes, (len1 + len2 + len3) as u64);
    assert_eq!(stats.get_failures, 1);
    assert_eq!(stats.verify_failures, 0);
    assert_eq!(stats.hot_hits, 0);
    assert_eq!(stats.resident_bytes, 0);

    // 5) Post-recovery query-phase corruption on exclusive part 3 rejects the
    // whole batch immediately without reading part 4 in the query phase.
    f.peer.clear_exchanges();
    let mut corrupt3 = f.parts[3].bytes.clone();
    corrupt3[0] ^= 1;
    let err = f
        .query_scripted(
            &index,
            &grants,
            ids,
            req,
            BATCH_LIMITS,
            &[
                (&key1, GetReply::Stored),
                (&key2, GetReply::Stored),
                (&key3, GetReply::Stored),
                (&key4, GetReply::Stored),
                (&key1, GetReply::Stored),
                (&key2, GetReply::Stored),
                (&key3, GetReply::Raw200(&corrupt3)),
            ],
        )
        .unwrap_err();
    f.peer.idle();
    assert!(matches!(
        err,
        ColdWindowError::Read(WindowQueryError::Contract(ContractError::CorruptFormat(_)))
    ));
    assert_eq!(f.peer.exchanges().len(), 7);
    let stats = f.tier.cache_stats().unwrap();
    assert_eq!(stats.object_gets, 7);
    assert_eq!(stats.fetched_bytes, (2 * len1 + 2 * len2 + len3) as u64);
    assert_eq!(stats.get_failures, 1);
    assert_eq!(stats.verify_failures, 1);
    assert_eq!(stats.hot_hits, 0);
    assert_eq!(stats.resident_bytes, 0);

    // 6) Non-empty projection (either trusted root or copied part), non-zero
    // cache tier, stats-disabled tier, or missing local original are rejected
    // before any S3 GET so local copies or caches can never mask object errors.
    f.peer.clear_exchanges();
    let err = index
        .query_batch_with_receipts(
            &f.pool,
            &grants,
            ids,
            req,
            ReceiptSource {
                local_root: f.root.path(),
                tier: &mut f.tier,
            },
            BATCH_LIMITS,
        )
        .unwrap_err();
    assert_eq!(
        err,
        ColdWindowError::Read(WindowQueryError::Contract(ContractError::InvalidArgument(
            "cold batch requires an empty projection"
        )))
    );

    let populated = tempdir().unwrap();
    let part1_name = l1_part_filename(f.parts[1].meta.part_id);
    fs::copy(
        f.root.path().join(&part1_name),
        populated.path().join(&part1_name),
    )
    .unwrap();
    let err = index
        .query_batch_with_receipts(
            &f.pool,
            &grants,
            ids,
            req,
            ReceiptSource {
                local_root: populated.path(),
                tier: &mut f.tier,
            },
            BATCH_LIMITS,
        )
        .unwrap_err();
    assert_eq!(
        err,
        ColdWindowError::Read(WindowQueryError::Contract(ContractError::InvalidArgument(
            "cold batch requires an empty projection"
        )))
    );

    let mut warm_tier = ColdTier::start_with_cache_stats(
        f.peer.client(WAIT),
        BATCH_LIMITS.batch.window.max_part_bytes,
        1 << 20,
    )
    .unwrap();
    let err = index
        .query_batch_with_receipts(
            &f.pool,
            &grants,
            ids,
            req,
            ReceiptSource {
                local_root: f.projection.path(),
                tier: &mut warm_tier,
            },
            BATCH_LIMITS,
        )
        .unwrap_err();
    assert_eq!(
        err,
        ColdWindowError::Read(WindowQueryError::Contract(ContractError::InvalidArgument(
            "cold batch requires verified zero cache capacity"
        )))
    );

    let mut nostats_tier = ColdTier::start(
        f.peer.client(WAIT),
        BATCH_LIMITS.batch.window.max_part_bytes,
        0,
    )
    .unwrap();
    let err = index
        .query_batch_with_receipts(
            &f.pool,
            &grants,
            ids,
            req,
            ReceiptSource {
                local_root: f.projection.path(),
                tier: &mut nostats_tier,
            },
            BATCH_LIMITS,
        )
        .unwrap_err();
    assert_eq!(
        err,
        ColdWindowError::Read(WindowQueryError::Contract(ContractError::InvalidArgument(
            "cold batch requires verified zero cache capacity"
        )))
    );

    // Missing retained local original fails admission before any S3 GET.
    let part2_path = f
        .root
        .path()
        .join(l1_part_filename(f.parts[2].meta.part_id));
    let saved_path = part2_path.with_extension("saved");
    fs::rename(&part2_path, &saved_path).unwrap();
    let err = f
        .query_scripted(&index, &grants, ids, req, BATCH_LIMITS, &[])
        .unwrap_err();
    fs::rename(&saved_path, &part2_path).unwrap();
    assert!(matches!(
        err,
        ColdWindowError::Read(WindowQueryError::Contract(ContractError::StorageIo(_)))
    ));

    f.peer.idle();
    assert!(f.peer.exchanges().is_empty());
    f.assert_originals_intact();
}

#[test]
fn s3_reopened_batch_rejects_unauthorized_stale_and_invalid_batches_with_zero_s3_io() {
    let (mut f, _) = BatchFixture::archived_and_reopened();
    let index = f.window_index(TENANT, 7);
    let other_index = f.window_index(OTHER, 7);
    let req = window_req(TABLET, TENANT, 450, 550, 7);
    let ids = &[SERIES_B, SERIES_A, SERIES_EX, SERIES_MISS];

    let run = |f: &mut BatchFixture,
               idx: &ColdWindowIndex,
               grants: &BTreeMap<SeriesId, L1Window>,
               series: &[SeriesId],
               request: L1Window| {
        idx.query_batch_with_receipts(
            &f.pool,
            grants,
            series,
            request,
            ReceiptSource {
                local_root: f.projection.path(),
                tier: &mut f.tier,
            },
            BATCH_LIMITS,
        )
    };

    let base_grants = uniform_grants(req, ids);

    // Empty and duplicate ID lists.
    assert_eq!(
        run(&mut f, &index, &base_grants, &[], req).unwrap_err(),
        ColdWindowError::Read(WindowQueryError::Contract(ContractError::InvalidArgument(
            "empty cold batch"
        )))
    );
    assert_eq!(
        run(
            &mut f,
            &index,
            &base_grants,
            &[SERIES_A, SERIES_B, SERIES_A],
            req
        )
        .unwrap_err(),
        ColdWindowError::Read(WindowQueryError::Contract(ContractError::InvalidArgument(
            "duplicate cold batch ID"
        )))
    );

    // Missing or mismatched grant for any member of the batch.
    let mut missing_grant = base_grants.clone();
    missing_grant.remove(&SERIES_EX);
    assert_eq!(
        run(&mut f, &index, &missing_grant, ids, req).unwrap_err(),
        ColdWindowError::Read(WindowQueryError::Contract(ContractError::InvalidArgument(
            "cold batch outside series grant"
        )))
    );
    for wrong in [
        window_req(TABLET, TENANT, 450, 500, 7),
        window_req(TABLET, OTHER, 450, 550, 7),
        window_req(TabletId(2), TENANT, 450, 550, 7),
        window_req(TABLET, TENANT, 450, 550, 6),
    ] {
        let mut policy = base_grants.clone();
        policy.insert(SERIES_B, wrong);
        assert_eq!(
            run(&mut f, &index, &policy, ids, req).unwrap_err(),
            ColdWindowError::Read(WindowQueryError::Contract(ContractError::InvalidArgument(
                "cold batch outside series grant"
            )))
        );
    }

    // Foreign series inside TENANT (even if placed into grants).
    let mut foreign_grants = base_grants.clone();
    foreign_grants.insert(FOREIGN, req);
    assert!(matches!(
        run(&mut f, &index, &foreign_grants, &[SERIES_A, FOREIGN], req),
        Err(ColdWindowError::Index(ColdIndexError::Storage(
            ContractError::UnknownSeriesId {
                series_id: FOREIGN,
                ..
            }
        )))
    ));

    // TENANT series queried through OTHER tenant's index.
    let other_req = window_req(TABLET, OTHER, 450, 550, 7);
    let other_grants = uniform_grants(other_req, &[SERIES_A]);
    assert!(matches!(
        run(&mut f, &other_index, &other_grants, &[SERIES_A], other_req),
        Err(ColdWindowError::Index(ColdIndexError::Storage(
            ContractError::UnknownSeriesId {
                series_id: SERIES_A,
                ..
            }
        )))
    ));

    // Wrong tenant request against TENANT index.
    let foreign_only_grants = uniform_grants(other_req, &[FOREIGN]);
    assert_eq!(
        run(&mut f, &index, &foreign_only_grants, &[FOREIGN], other_req).unwrap_err(),
        ColdWindowError::Index(ColdIndexError::StaleIndex)
    );

    // Wrong tablet request.
    let wrong_tablet_req = window_req(TabletId(2), TENANT, 450, 550, 7);
    let wrong_tablet_grants = uniform_grants(wrong_tablet_req, &[SERIES_A]);
    assert!(matches!(
        run(
            &mut f,
            &index,
            &wrong_tablet_grants,
            &[SERIES_A],
            wrong_tablet_req
        ),
        Err(ColdWindowError::Index(ColdIndexError::Storage(
            ContractError::UnknownTablet(TabletId(2))
        )))
    ));

    // Watermark beyond index cut (cut 8 vs index cut 7).
    let cut8_req = window_req(TABLET, TENANT, 450, 550, 8);
    let cut8_grants = uniform_grants(cut8_req, &[SERIES_A, SERIES_B]);
    assert_eq!(
        run(
            &mut f,
            &index,
            &cut8_grants,
            &[SERIES_A, SERIES_B],
            cut8_req
        )
        .unwrap_err(),
        ColdWindowError::Index(ColdIndexError::StaleIndex)
    );

    // Watermark beyond committed_seq.
    let cut99_req = window_req(TABLET, TENANT, 450, 550, 99);
    let cut99_grants = uniform_grants(cut99_req, &[SERIES_A, SERIES_B]);
    assert!(matches!(
        run(
            &mut f,
            &index,
            &cut99_grants,
            &[SERIES_A, SERIES_B],
            cut99_req
        ),
        Err(ColdWindowError::Index(ColdIndexError::Storage(
            ContractError::ReadWatermarkNotReached { .. }
        )))
    ));

    // Reopening the pool in place invalidates the earlier catalog generation.
    {
        let mut pool = f.pool.lock();
        reopen_in_place(&mut pool);
    }
    assert_eq!(
        run(&mut f, &index, &base_grants, ids, req).unwrap_err(),
        ColdWindowError::Index(ColdIndexError::StaleIndex)
    );

    // Fencing the tablet to a newer epoch invalidates a freshly rebuilt index.
    let fresh = f.window_index(TENANT, 7);
    f.pool.lock().fence_tablet(TABLET, Epoch(2)).unwrap();
    assert!(matches!(
        run(&mut f, &fresh, &base_grants, ids, req),
        Err(ColdWindowError::Index(ColdIndexError::Storage(_)))
    ));

    f.peer.idle();
    assert!(f.peer.exchanges().is_empty());
    let stats = f.tier.cache_stats().unwrap();
    assert_eq!(stats.object_gets, 0);
    assert_eq!(stats.fetched_bytes, 0);
    f.assert_originals_intact();
}
