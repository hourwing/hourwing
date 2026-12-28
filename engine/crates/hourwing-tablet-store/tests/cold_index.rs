// SPDX-License-Identifier: Apache-2.0
//! Exercise the opt-in planner on sealed HWPART01 files. The reference opens
//! every L1 file in the scope and filters decoded rows without using indexes.
#[path = "cold_index/estimate.rs"]
mod estimate;

use hourwing_faultfs::{DescriptorLimitGuard, Fs, Open, PageFile, PageKind, RealFs};
use hourwing_tablet_contract::parts::SeriesTimeBatch;
use hourwing_tablet_contract::{
    CanonicalLabel, ContractError, CoverageManifest, Epoch, NodeId, NodeReplicateBatch, OriginSeq,
    ReadWatermark, SampleValue, ScopeGroupId, ScopeId, SeriesDef, SeriesId, SimClock,
    SimStepEngine, SingleScopePartMeta, SlotRange, SubBatchId, TabletId, TabletRegistration,
    TabletReplicateFrame, TabletRole, TabletSeq, TabletStorageEngine, TimeRange, TimedSample,
};
use hourwing_tablet_store::store_pool::cold_index::{
    ColdIndexBudget, ColdIndexError, ColdL1Scope, ColdQueryBudget,
};
use hourwing_tablet_store::{
    dedup_samples_lww, l1_part_filename, L1PartReader, PersistentTabletPool, TabletPoolConfig,
};
use std::path::Path;
use std::sync::Arc;

type Pool = PersistentTabletPool<RealFs, SimClock>;
// Scratch descriptor limits and mapping counters are process-wide.
static MAPPINGS: parking_lot::Mutex<()> = parking_lot::Mutex::new(());
const TABLET: TabletId = TabletId(1);
const SECOND: TabletId = TabletId(2);
const TENANT: ScopeId = ScopeId(2);
const OTHER: ScopeId = ScopeId(3);
const EPOCH: Epoch = Epoch(1);
const A: SeriesId = SeriesId(1);
const AUX: SeriesId = SeriesId(2);
const B: SeriesId = SeriesId(3);
const FOREIGN: SeriesId = SeriesId(4);

const BUILD: ColdIndexBudget = ColdIndexBudget {
    max_catalog_parts: 8,
    max_index_bytes: 4096,
};
const QUERY: ColdQueryBudget = ColdQueryBudget {
    max_examined_parts: 8,
    max_index_blocks: 8,
    max_candidates: 8,
};

fn scope(cut: u64) -> ColdL1Scope {
    ColdL1Scope {
        tablet_id: TABLET,
        scope_id: TENANT,
        watermark: ReadWatermark::new(EPOCH, TabletSeq(cut)),
    }
}

fn window(start: i64, end: i64) -> TimeRange {
    TimeRange::inclusive(start, end).unwrap()
}

fn open(root: &Path) -> Pool {
    Pool::open(
        RealFs::default(),
        root,
        Arc::new(SimClock::new(1_000_000)),
        TabletPoolConfig::default(),
    )
    .unwrap()
}

fn seal(
    pool: &mut Pool,
    tablet_id: TabletId,
    scope_id: ScopeId,
    new_ids: &[SeriesId],
    points: &[(SeriesId, i64)],
) {
    let seq = pool
        .tablet_fence_state(tablet_id)
        .unwrap()
        .durable_seq
        .checked_next()
        .unwrap();
    let origin = OriginSeq::new(EPOCH, seq, 0);
    let inline_series_defs = new_ids
        .iter()
        .map(|&id| {
            let name = CanonicalLabel::new("__name__", format!("gauge_{}", id.0)).unwrap();
            SeriesDef::new(scope_id, id, vec![name], origin).unwrap()
        })
        .collect();
    let samples = points
        .iter()
        .map(|&(series_id, timestamp_ms)| TimedSample {
            series_id,
            timestamp_ms,
            start_timestamp_ms: 0,
            value: SampleValue::Float((tablet_id.0 * 100 + seq.0) as f64),
            origin,
        })
        .collect();
    let ack = pool.apply_node_replicate_batch(NodeReplicateBatch {
        frames: vec![TabletReplicateFrame {
            tablet_id,
            epoch: EPOCH,
            tablet_seq: seq,
            scope_id,
            sub_batch_id: SubBatchId(seq.0.into()),
            payload_sha256: [seq.0 as u8; 32],
            inline_series_defs,
            samples,
            exemplars: vec![],
            piggybacked_committed_seq: seq,
        }],
    });
    assert!(matches!(ack.results.as_slice(), [Ok(_)]), "{ack:?}");
    let l0 = pool.sim_step_checkpoint_l0().unwrap();
    assert_eq!(l0.len(), 1);
    let parts = pool.sim_step_compact_l0_to_l1(l0[0].part_id).unwrap();
    assert_eq!(parts.len(), 1);
}

fn populate(root: &Path) -> Pool {
    let mut pool = open(root);
    let slots = SlotRange::new(0, 127).unwrap();
    // Different groups can use the same raw series ID on different tablets.
    for (tablet, group) in [(TABLET, ScopeGroupId::SHARED), (SECOND, ScopeGroupId(1))] {
        pool.register_tablet(TabletRegistration::standard(
            group,
            tablet,
            slots,
            EPOCH,
            TabletRole::Secondary,
            CoverageManifest::new_full(group, tablet, slots, EPOCH),
        ))
        .unwrap();
    }
    seal(
        &mut pool,
        TABLET,
        TENANT,
        &[A, AUX],
        &[(A, -1_000_000), (AUX, -999_999)],
    );
    // Starts in the previous bucket. Both the zero crossing and its right
    // endpoint must find this part without registering it a second time.
    seal(
        &mut pool,
        TABLET,
        TENANT,
        &[],
        &[(A, -100_001), (A, 9), (A, 100_001), (AUX, 0)],
    );
    seal(&mut pool, TABLET, TENANT, &[B], &[(A, 9), (B, 10)]);
    seal(&mut pool, TABLET, TENANT, &[], &[(B, 9)]);
    seal(&mut pool, TABLET, TENANT, &[], &[(A, 8), (B, 9)]);
    seal(&mut pool, TABLET, TENANT, &[], &[(A, 1_000_000)]);
    seal(&mut pool, TABLET, OTHER, &[FOREIGN], &[(FOREIGN, 9)]);
    seal(&mut pool, SECOND, TENANT, &[A], &[(A, 9)]);
    pool
}

fn read<'a>(
    root: &Path,
    parts: impl IntoIterator<Item = &'a SingleScopePartMeta>,
    scope: ColdL1Scope,
    series: SeriesId,
    range: TimeRange,
    full: bool,
) -> Vec<TimedSample> {
    let fs = RealFs::default();
    let mut rows = Vec::new();
    for part in parts {
        assert_eq!(
            (part.tablet_id, part.scope_id),
            (scope.tablet_id, scope.scope_id)
        );
        let file = fs
            .open(&root.join(l1_part_filename(part.part_id)), Open::READ)
            .unwrap();
        let reader = L1PartReader::open(file).unwrap();
        assert_eq!(reader.meta().part_id, part.part_id);
        assert_eq!(reader.meta().tablet_id, scope.tablet_id);
        assert_eq!(reader.meta().scope_id, scope.scope_id);
        if full {
            rows.extend(
                reader
                    .read_all_samples()
                    .unwrap()
                    .into_iter()
                    .filter(|row| {
                        row.series_id == series
                            && (range.min_ts..=range.max_ts).contains(&row.timestamp_ms)
                            && row.origin.is_visible_at(scope.watermark)
                    }),
            );
        } else {
            rows.extend(reader.query_series(series, scope.watermark, range).unwrap());
        }
    }
    dedup_samples_lww(rows, None)
}

#[test]
fn paged_parts_match_full_decode_across_partitions_and_tenants() {
    let _serial = MAPPINGS.lock();
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let pool = populate(root);
    let catalog = pool.l1_parts(TABLET).unwrap();
    assert_eq!(catalog.len(), 7);
    let mut batch = SeriesTimeBatch::default();
    for part in &catalog {
        let bounds = &part.series_time_bounds;
        for block in 0..bounds.block_count() {
            batch.push(bounds, block);
        }
    }
    assert!(batch.bytes() > 0);
    {
        // Force scratch lookups through the read-only mapping. Count first
        // accesses per view independently of the planner's own accounting.
        let _limit = DescriptorLimitGuard::new(0);
        batch
            .seal(RealFs::default().page_writer(root).unwrap().unwrap())
            .unwrap();
    }
    assert!(catalog
        .iter()
        .all(|p| p.series_time_bounds.heap_bytes() == 0));

    let pins = || {
        PageFile::metrics_snapshot()
            .kind(PageKind::Bounds)
            .pin_from_as_ref_total
    };
    let before = pins();
    let domain = scope(7);
    let index = pool.build_cold_l1_index(domain, BUILD).unwrap();
    assert_eq!(index.part_count(), 6);
    let narrow = window(9, 9);
    let headers_only = ColdQueryBudget {
        max_index_blocks: 0,
        ..QUERY
    };
    let coarse = pool
        .select_cold_l1_parts(domain, A, narrow, Some(&index), headers_only)
        .unwrap();
    assert_eq!(coarse.unverified_parts, 4);
    assert_eq!(pins(), before);
    let selected = pool
        .select_cold_l1_parts(domain, A, narrow, Some(&index), QUERY)
        .unwrap();
    // Of six parts, two are far away. One lacks A and one has A only at 8.
    assert_eq!(selected.examined_parts, 4);
    assert_eq!(selected.index_blocks, 4);
    assert_eq!(selected.unverified_parts, 0);
    // Three overlapping parts have packed bounds. The B-only singleton
    // stays inline, and the older packed part must not fault in.
    assert_eq!(pins() - before, 3);
    assert_eq!(selected.parts, [&catalog[1], &catalog[2]]);
    let reference = || catalog.iter().filter(|p| p.scope_id == TENANT);
    for (series, range, candidates) in [
        (A, narrow, 2),
        (B, narrow, 2),
        (A, window(-100_001, -100_001), 1),
        (A, window(100_001, 100_001), 1),
        (A, window(-100_001, 100_001), 3),
        (A, window(11, 999), 1), // bounds overlap but there are no points
        (A, window(2_000_000, 2_000_000), 0),
        (A, CoverageManifest::ALL_TIME, 5),
    ] {
        let plan = pool
            .select_cold_l1_parts(domain, series, range, Some(&index), QUERY)
            .unwrap();
        assert_eq!(plan.parts.len(), candidates, "{series:?} {range:?}");
        assert!(plan
            .parts
            .windows(2)
            .all(|pair| pair[0].part_id < pair[1].part_id));
        let rows = read(root, plan.parts, domain, series, range, false);
        assert_eq!(rows, read(root, reference(), domain, series, range, true));
        if series == A && range == narrow {
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].origin.tablet_seq, 3);
        }
    }
    for (other, series) in [
        (
            ColdL1Scope {
                scope_id: OTHER,
                ..domain
            },
            FOREIGN,
        ),
        (
            ColdL1Scope {
                tablet_id: SECOND,
                ..scope(1)
            },
            A,
        ),
    ] {
        let own = pool.build_cold_l1_index(other, BUILD).unwrap();
        let plan = pool
            .select_cold_l1_parts(other, series, narrow, Some(&own), QUERY)
            .unwrap();
        assert_eq!(plan.parts.len(), 1);
        let all = pool.l1_parts(other.tablet_id).unwrap();
        let all = all.iter().filter(|p| p.scope_id == other.scope_id);
        assert_eq!(
            read(root, plan.parts, other, series, narrow, false),
            read(root, all, other, series, narrow, true)
        );
    }
}

#[test]
fn exact_budgets_allow_a_complete_plan_or_return_an_error() {
    let _serial = MAPPINGS.lock();
    let tmp = tempfile::tempdir().unwrap();
    let pool = populate(tmp.path());
    let domain = scope(7);
    let range = window(9, 9);
    let bytes = pool.build_cold_l1_index(domain, BUILD).unwrap().bytes();
    let exact = ColdIndexBudget {
        max_catalog_parts: 7,
        max_index_bytes: bytes,
    };
    for budget in [
        ColdIndexBudget {
            max_catalog_parts: 6,
            ..exact
        },
        ColdIndexBudget {
            max_index_bytes: bytes - 1,
            ..exact
        },
    ] {
        assert!(matches!(
            pool.build_cold_l1_index(domain, budget),
            Err(ColdIndexError::BuildBudget)
        ));
    }
    let index = pool.build_cold_l1_index(domain, exact).unwrap();
    assert_eq!(index.bytes(), bytes);
    let limits = ColdQueryBudget {
        max_examined_parts: 4,
        max_index_blocks: 4,
        max_candidates: 2,
    };
    let plan = pool
        .select_cold_l1_parts(domain, A, range, Some(&index), limits)
        .unwrap();
    assert_eq!(plan.parts.len(), 2);
    for budget in [
        ColdQueryBudget {
            max_examined_parts: 3,
            ..limits
        },
        ColdQueryBudget {
            max_candidates: 1,
            ..limits
        },
        ColdQueryBudget {
            max_index_blocks: 0,
            ..limits
        },
    ] {
        assert_eq!(
            pool.select_cold_l1_parts(domain, A, range, Some(&index), budget)
                .unwrap_err(),
            ColdIndexError::QueryBudget
        );
    }
    // The same header limit cannot pay for a full catalog fallback.
    assert_eq!(
        pool.select_cold_l1_parts(domain, A, range, None, limits)
            .unwrap_err(),
        ColdIndexError::QueryBudget
    );
    let without = pool
        .select_cold_l1_parts(domain, A, range, None, QUERY)
        .unwrap();
    assert_eq!(without.examined_parts, 7);
    assert_eq!(without.parts, plan.parts);
    let expected = read(tmp.path(), plan.parts, domain, A, range, false);
    for index in [Some(&index), None] {
        let headers_only = ColdQueryBudget {
            max_index_blocks: 0,
            ..QUERY
        };
        let coarse = pool
            .select_cold_l1_parts(domain, A, range, index, headers_only)
            .unwrap();
        assert_eq!(coarse.index_blocks, 0);
        assert_eq!(coarse.unverified_parts, 4);
        assert_eq!(coarse.parts.len(), 4);
        assert_eq!(
            read(tmp.path(), coarse.parts, domain, A, range, false),
            expected
        );
    }
}

#[test]
fn stale_catalog_cut_or_scope_never_silently_reuses_candidates() {
    let _serial = MAPPINGS.lock();
    let tmp = tempfile::tempdir().unwrap();
    let mut pool = populate(tmp.path());
    let range = window(9, 9);
    let domain = scope(7);
    let index = pool.build_cold_l1_index(domain, BUILD).unwrap();
    let old = scope(2);
    let historical = pool.build_cold_l1_index(old, BUILD).unwrap();
    let plan = pool
        .select_cold_l1_parts(old, A, range, Some(&historical), QUERY)
        .unwrap();
    let rows = read(tmp.path(), plan.parts, old, A, range, false);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].origin.tablet_seq, 2);
    for mismatched in [
        old,
        ColdL1Scope {
            scope_id: OTHER,
            ..domain
        },
        ColdL1Scope {
            tablet_id: SECOND,
            ..scope(1)
        },
    ] {
        assert_eq!(
            pool.select_cold_l1_parts(mismatched, A, range, Some(&index), QUERY)
                .unwrap_err(),
            ColdIndexError::StaleIndex
        );
    }
    // Neither a missing partition index nor a zero probe budget authorizes an
    // ID in a different scope, or a definition newer than the read watermark.
    for (read_scope, series, matching) in [(old, B, &historical), (domain, FOREIGN, &index)] {
        for supplied in [Some(matching), None] {
            let budget = ColdQueryBudget {
                max_index_blocks: 0,
                ..QUERY
            };
            assert!(matches!(
                pool.select_cold_l1_parts(read_scope, series, range, supplied, budget),
                Err(ColdIndexError::Storage(
                    ContractError::UnknownSeriesId { .. }
                ))
            ));
        }
    }
    assert!(matches!(
        pool.select_cold_l1_parts(scope(8), A, range, None, QUERY),
        Err(ColdIndexError::Storage(
            ContractError::ReadWatermarkNotReached { .. }
        ))
    ));

    seal(&mut pool, TABLET, TENANT, &[], &[(A, 9)]);
    // Request the original cut again. Only the catalog changed.
    assert_eq!(
        pool.select_cold_l1_parts(domain, A, range, Some(&index), QUERY)
            .unwrap_err(),
        ColdIndexError::StaleIndex
    );
    let current = scope(8);
    let rebuilt = pool.build_cold_l1_index(current, BUILD).unwrap();
    let plan = pool
        .select_cold_l1_parts(current, A, range, Some(&rebuilt), QUERY)
        .unwrap();
    assert_eq!(plan.parts.len(), 3);
    assert_eq!(
        read(tmp.path(), plan.parts, current, A, range, false)[0]
            .origin
            .tablet_seq,
        8
    );
    drop(pool);
    let mut pool = open(tmp.path());
    assert_eq!(
        pool.select_cold_l1_parts(current, A, range, Some(&rebuilt), QUERY)
            .unwrap_err(),
        ColdIndexError::StaleIndex
    );
    let fresh = pool.build_cold_l1_index(current, BUILD).unwrap();
    assert_eq!(
        pool.select_cold_l1_parts(current, A, range, Some(&fresh), QUERY)
            .unwrap()
            .parts
            .len(),
        3
    );
    pool.fence_tablet(TABLET, Epoch(2)).unwrap();
    for supplied in [Some(&fresh), None] {
        assert!(matches!(
            pool.select_cold_l1_parts(current, A, range, supplied, QUERY),
            Err(ColdIndexError::Storage(ContractError::RoleMismatch { .. }))
        ));
    }
}

#[test]
fn a_backfill_gap_cannot_look_like_an_empty_partition() {
    let _serial = MAPPINGS.lock();
    let tmp = tempfile::tempdir().unwrap();
    let mut pool = open(tmp.path());
    let group = ScopeGroupId::SHARED;
    let slots = SlotRange::new(0, 127).unwrap();
    let missing = window(0, 5);
    let coverage = CoverageManifest::new_enrolling_with_backfill(
        group,
        TABLET,
        slots,
        EPOCH,
        TabletSeq::FIRST,
        Some(missing),
        NodeId(1),
    )
    .unwrap();
    pool.register_tablet(TabletRegistration::backfilling_secondary(
        group,
        TABLET,
        slots,
        EPOCH,
        TabletSeq::FIRST,
        Default::default(),
        coverage,
    ))
    .unwrap();
    seal(&mut pool, TABLET, TENANT, &[A], &[(A, 9)]);
    let domain = scope(2);
    let index = pool.build_cold_l1_index(domain, BUILD).unwrap();
    for supplied in [Some(&index), None] {
        assert!(matches!(
            pool.select_cold_l1_parts(domain, A, missing, supplied, QUERY),
            Err(ColdIndexError::Storage(ContractError::CoverageGap(_)))
        ));
        let plan = pool
            .select_cold_l1_parts(domain, A, window(9, 9), supplied, QUERY)
            .unwrap();
        assert_eq!(plan.parts.len(), 1);
    }
}
