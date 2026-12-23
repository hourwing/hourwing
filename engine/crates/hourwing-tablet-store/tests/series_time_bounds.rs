// SPDX-License-Identifier: Apache-2.0
//! Exact part indexes across paging, cold queries and recovery.
use hourwing_faultfs::{CrashFs, DescriptorLimitGuard, Fs, PageFile, PageKind, RealFs};
use hourwing_tablet_contract::parts::{SeriesIdBitmap, SeriesTimeBatch};
use hourwing_tablet_contract::{
    CanonicalLabel, CoverageManifest, Epoch, NodeReplicateBatch, NodeWriteBatch, OriginSeq,
    ReadWatermark, SampleValue, ScopeGroupId, ScopeId, SeriesDef, SeriesId, SeriesTimeBounds,
    SeriesTimeIndex, SimClock, SimStepEngine, SlotId, SlotRange, SubBatchId, TabletId,
    TabletRegistration, TabletReplicateFrame, TabletRole, TabletSeq, TabletStorageEngine,
    TabletWriteSubBatch, TimeRange, TimedSample,
};
use hourwing_tablet_store::{
    OnlineMaintenance, PersistentTabletPool, TabletPoolConfig, WindowQueryError,
};
use parking_lot::Mutex;
use std::sync::Arc;

// PageFile counters are shared within this test binary.
static MAPPINGS: Mutex<()> = Mutex::new(());
const SCOPE: ScopeId = ScopeId(2);
const EPOCH: Epoch = Epoch(1);

#[test]
fn shared_image_preserves_old_pins_and_faults_back_after_the_last_reader() {
    let _serial = MAPPINGS.lock();
    let tmp = tempfile::tempdir().unwrap();
    let fs = RealFs::default();
    let rows: Vec<_> = (1..=8200)
        .map(|i| SeriesTimeBounds {
            series_id: SeriesId::encode(SlotId(5), 2 * i).unwrap(),
            time_range: TimeRange::inclusive(-(i as i64), i as i64).unwrap(),
        })
        .collect();
    let a = SeriesTimeIndex::from(rows.clone());
    let b = SeriesTimeIndex::from(rows[..37].to_vec());
    let mut ids = SeriesIdBitmap::new();
    for row in &rows {
        ids.insert(row.series_id);
    }
    ids.share_index(&a).unwrap();
    let mut scan = ids.iter();
    assert_eq!(scan.next(), Some(rows[0].series_id.0));
    let mut writer = ids.clone();
    let old = a.view();
    let mut batch = SeriesTimeBatch::default();
    for index in [&a, &b] {
        for block in 0..index.block_count() {
            batch.push(index, block);
        }
    }
    let bytes = batch.bytes() as u64;
    assert!(bytes > 0 && bytes < rows.len() as u64 * 24);
    assert_eq!(bytes, (a.packed_bytes() + b.packed_bytes()) as u64);
    let mut stale = SeriesTimeBatch::default();
    stale.push(&a, 0);
    let baseline = PageFile::mapped_bytes();
    let touched = PageFile::touched_bytes();
    let released = PageFile::released_bytes();
    let before_copy_at = PageFile::metrics_snapshot()
        .kind(PageKind::Bounds)
        .copy_at_ok_total;
    batch
        .seal(fs.page_writer(tmp.path()).unwrap().unwrap())
        .unwrap();
    assert_eq!(
        stale
            .seal_with_counts(fs.page_writer(tmp.path()).unwrap().unwrap())
            .unwrap(),
        (0, 0)
    );
    assert_eq!(a.heap_bytes() + b.heap_bytes(), 0);
    assert_eq!(PageFile::mapped_bytes(), baseline + bytes);
    assert_eq!(PageFile::touched_bytes(), touched);
    assert!(old.iter().eq(rows.iter().copied()));
    assert_eq!(ids.len(), rows.len() as u64);
    assert!(ids.shares_index(&a));
    assert_eq!(PageFile::touched_bytes(), touched);
    let pin = b.view();
    assert_eq!(pin.lookup(rows[1].series_id), Some(rows[1].time_range));
    // Cold FD-backed bounds serve lookups and scans via positional copy_at
    // without touching the mmap or triggering Darwin remap churn.
    assert_eq!(PageFile::touched_bytes(), touched);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let read = a.view();
            for i in [0, 1, 8191, 8192, 8199] {
                assert_eq!(read.lookup(rows[i].series_id), Some(rows[i].time_range));
                assert!(ids.contains(rows[i].series_id));
            }
            for local in [1, 16383, 16385, 16387, 16401] {
                let missing = SeriesId::encode(SlotId(5), local).unwrap();
                assert!(!ids.contains(missing));
                assert!(read.lookup(missing).is_none());
            }
            assert!(read.iter().eq(rows.iter().copied()));
        });
        let extra = SeriesId::encode(SlotId(5), 16385).unwrap();
        assert!(!writer.insert(rows[8192].series_id));
        assert!(writer.shares_index(&a));
        assert!(writer.insert(extra));
        assert!(!writer.insert(extra));
        assert!(!writer.shares_index(&a));
        assert!(!ids.contains(extra));
        assert!(scan.eq(rows[1..].iter().map(|row| row.series_id.0)));
        assert_eq!(SeriesIdBitmap::union_cardinality([&ids, &writer]), 8201);
    });
    assert_eq!(PageFile::touched_bytes(), touched);
    assert!(pin.iter().eq(rows[..37].iter().copied()));
    drop(pin);
    assert_eq!(PageFile::touched_bytes(), touched);
    assert_eq!(PageFile::released_bytes(), released);
    assert!(ids.iter().eq(rows.iter().map(|row| row.series_id.0)));
    assert_eq!(PageFile::released_bytes(), released);
    assert_eq!(PageFile::touched_bytes(), touched);
    assert_eq!(a, SeriesTimeIndex::from(rows));
    assert_eq!(PageFile::touched_bytes(), touched);
    assert!(
        PageFile::metrics_snapshot()
            .kind(PageKind::Bounds)
            .copy_at_ok_total
            > before_copy_at
    );
    assert_eq!(tmp.path().read_dir().unwrap().count(), 0);
}

#[test]
fn scratch_failure_keeps_the_entire_batch_readable() {
    let tmp = tempfile::tempdir().unwrap();
    let fs = RealFs::default();
    let mut batch = SeriesTimeBatch::default();
    let indexes: Vec<_> = (1..=3)
        .map(|id| {
            let rows: Vec<_> = (1..=5)
                .map(|local| SeriesTimeBounds {
                    series_id: SeriesId::encode(SlotId(id), local).unwrap(),
                    time_range: CoverageManifest::ALL_TIME,
                })
                .collect();
            let index = SeriesTimeIndex::from(rows.clone());
            batch.push(&index, 0);
            (index, rows)
        })
        .collect();
    let writer = fs.page_writer(tmp.path()).unwrap().unwrap();
    // An outstanding scratch writer on a failed session must never publish.
    assert!(fs.sync_dir(&tmp.path().join("missing")).is_err());
    assert!(batch.seal(writer).is_err());
    for (index, rows) in indexes {
        assert!(index.heap_bytes() > 0);
        assert_eq!(index.heap_bytes(), index.packed_bytes());
        assert!(index.iter().eq(rows));
    }
}

type Pool<F> = PersistentTabletPool<F, SimClock>;

#[test]
fn latest_matches_full_read_for_exact_replica_ties_through_compaction() {
    let _serial = MAPPINGS.lock();
    let mut pool = Pool::open(
        CrashFs::new(),
        "/replica-ties",
        Arc::new(SimClock::new(1)),
        TabletPoolConfig::default(),
    )
    .unwrap();
    let tablet = TabletId(1);
    let group = ScopeGroupId::SHARED;
    let slots = SlotRange::new(0, 127).unwrap();
    pool.register_tablet(TabletRegistration::standard(
        group,
        tablet,
        slots,
        EPOCH,
        TabletRole::Secondary,
        CoverageManifest::new_full(group, tablet, slots, EPOCH),
    ))
    .unwrap();

    // A primary assigns distinct ordinals to repeats. Replication preserves
    // supplied origins, so exact ties can also reach the shared float header.
    let id = SeriesId::encode(SlotId(0), 1).unwrap();
    let mut defs = vec![SeriesDef::new(
        SCOPE,
        id,
        vec![CanonicalLabel::new("__name__", "gauge").unwrap()],
        OriginSeq::new(EPOCH, TabletSeq::FIRST, 0),
    )
    .unwrap()];
    let stale = f64::from_bits(0x7ff0_0000_0000_0002);
    let mut windows = Vec::new();
    let mut expected = Vec::new();
    for count in [2, 64] {
        for (first, last) in [(1.0, 2.0), (3.0, stale), (stale, 4.0), (5.0, 5.0)] {
            let seq = TabletSeq(expected.len() as u64 + 1);
            let origin = OriginSeq::new(EPOCH, seq, 0);
            let ts = seq.0 as i64 * 10;
            let mut samples = vec![
                TimedSample {
                    series_id: id,
                    timestamp_ms: ts,
                    start_timestamp_ms: 0,
                    value: SampleValue::Float(first),
                    origin,
                };
                count
            ];
            samples[count - 1].value = SampleValue::Float(last);
            let ack = pool.apply_node_replicate_batch(NodeReplicateBatch {
                frames: vec![TabletReplicateFrame {
                    tablet_id: tablet,
                    epoch: EPOCH,
                    tablet_seq: seq,
                    scope_id: SCOPE,
                    sub_batch_id: SubBatchId(seq.0.into()),
                    payload_sha256: [seq.0 as u8; 32],
                    piggybacked_committed_seq: seq,
                    inline_series_defs: std::mem::take(&mut defs),
                    samples,
                    exemplars: Vec::new(),
                }],
            });
            assert!(matches!(ack.results.as_slice(), [Ok(_)]), "{ack:?}");
            windows.push(TimeRange::inclusive(ts - 1, ts).unwrap());
            expected.push((ts, origin, last.to_bits()));
        }
    }
    assert_eq!(pool.compact_staging_rows(), 4 * 64);
    let wm = ReadWatermark::new(EPOCH, TabletSeq(expected.len() as u64));
    let check = |pool: &Pool<CrashFs>| {
        let read = |ranges: &[TimeRange], latest| {
            let mut found = Vec::new();
            pool.open_selected_read_view(tablet, SCOPE, wm, ranges)
                .unwrap()
                .visit_series_selected(
                    ranges,
                    None,
                    |_, out| {
                        out.extend_from_slice(ranges);
                        latest
                    },
                    |e| e,
                    |def, rows| {
                        assert_eq!(def.series_id, id);
                        for row in rows {
                            let SampleValue::Float(value) = row.value else {
                                panic!("expected float");
                            };
                            found.push((row.timestamp_ms, row.origin, value.to_bits()));
                        }
                        Ok(())
                    },
                )
                .unwrap();
            found
        };
        let full = read(&windows, false);
        assert_eq!(full, expected);
        for (window, winner) in windows.iter().zip(&full) {
            assert_eq!(read(std::slice::from_ref(window), true), [*winner]);
        }
        assert_eq!(read(&windows, true), full);
    };
    check(&pool);
    let parts = pool.sim_step_checkpoint_l0().unwrap();
    assert_eq!(parts.len(), 1);
    assert_eq!(pool.maintenance_backlog().0, 0);
    check(&pool);
    pool.sim_step_compact_l0_to_l1(parts[0].part_id).unwrap();
    check(&pool);
}

fn seed<F: Fs>(pool: &mut Pool<F>, tablet: TabletId, slot: SlotId) {
    let group = ScopeGroupId::SHARED;
    let slots = SlotRange::new(slot.0, slot.0 + 127).unwrap();
    pool.register_tablet(TabletRegistration::standard(
        group,
        tablet,
        slots,
        EPOCH,
        TabletRole::Primary,
        CoverageManifest::new_full(group, tablet, slots, EPOCH),
    ))
    .unwrap();
    let mut series_defs = Vec::new();
    let mut samples = Vec::new();
    for i in 0..32 {
        let labels = vec![
            CanonicalLabel::new("__name__", "test").unwrap(),
            CanonicalLabel::new("id", i.to_string()).unwrap(),
        ];
        let (def, _) = pool
            .allocate_series(tablet, SCOPE, slot, labels, OriginSeq::ZERO)
            .unwrap();
        samples.push((def.series_id, 1000 + i, SampleValue::Float(i as f64)));
        series_defs.push(def);
    }
    let result = pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: tablet,
            epoch: EPOCH,
            scope_id: SCOPE,
            sub_batch_id: SubBatchId(tablet.0.into()),
            payload_sha256: [1; 32],
            series_defs,
            samples,
            exemplars: Vec::new(),
        }],
    });
    assert!(matches!(result.results.as_slice(), [Ok(_)]), "{result:?}");
    pool.advance_committed_seq(tablet, EPOCH, TabletSeq::FIRST)
        .unwrap();
}

fn check_reads<F: Fs>(pool: &Pool<F>) {
    let wm = ReadWatermark::new(EPOCH, TabletSeq::FIRST);
    let window = TimeRange::inclusive(1007, 1010).unwrap();
    for tablet in [TabletId(1), TabletId(2)] {
        let view = pool
            .open_selected_read_view(tablet, SCOPE, wm, &[window])
            .unwrap();
        let mut times = Vec::new();
        view.visit_series(
            &[window],
            |_, selected| selected.push(window),
            |e| e,
            |_, rows| {
                times.extend(rows.iter().map(|row| row.timestamp_ms));
                Ok(())
            },
        )
        .unwrap();
        times.sort_unstable();
        assert_eq!(times, [1007, 1008, 1009, 1010]);
        let inspection = pool
            .open_inspection_read(tablet, SCOPE, wm, Some(CoverageManifest::ALL_TIME))
            .unwrap();
        let ranges = inspection.read().unwrap();
        assert_eq!(ranges.len(), 32);
        assert!(ranges
            .iter()
            .all(|(_, tr)| tr.is_some_and(|tr| tr.min_ts == tr.max_ts)));
        assert!(matches!(
            pool.query_scope_window_with_quota(tablet, SCOPE, wm, window, 3),
            Err(WindowQueryError::SeriesQuotaExceeded { .. })
        ));
        assert_eq!(
            pool.query_scope_window_with_quota(tablet, SCOPE, wm, window, 4)
                .unwrap()
                .active_series_in_window,
            4
        );
    }
    let mut recent = Vec::new();
    pool.visit_primary_series_since(1030, |_, _, _, ts| recent.push(ts));
    recent.sort_unstable();
    assert_eq!(recent, [1030, 1030, 1031, 1031]);
}

#[test]
fn l0_and_l1_share_a_recovery_budget_and_survive_cold_reads_in_both_catalogs() {
    let _serial = MAPPINGS.lock();
    let clock = Arc::new(SimClock::new(1));
    for v2 in [false, true] {
        let tmp = tempfile::tempdir().unwrap();
        let open = |budget| {
            Pool::open(
                RealFs::default(),
                tmp.path(),
                clock.clone(),
                TabletPoolConfig {
                    label_cache_bytes: budget,
                    ..TabletPoolConfig::default()
                },
            )
            .unwrap()
        };
        let mut pool = open(None);
        if v2 {
            pool.enable_catalog_v2();
        }
        seed(&mut pool, TabletId(1), SlotId(0));
        seed(&mut pool, TabletId(2), SlotId(128));
        pool.sim_step_checkpoint_l0().unwrap();
        let id = pool.l0_parts(TabletId(1)).unwrap()[0].part_id;
        pool.compact_l0_batch_to_l1(TabletId(1), &[id]).unwrap();
        let indexes = |pool: &Pool<RealFs>| {
            let l1 = &pool.l1_parts(TabletId(1)).unwrap()[0];
            let l0 = &pool.l0_parts(TabletId(2)).unwrap()[0].sections[0];
            assert!(l1.series_bitmap.shares_index(&l1.series_time_bounds));
            assert!(l0.series_bitmap.shares_index(&l0.series_time_bounds));
            [l1.series_time_bounds.clone(), l0.series_time_bounds.clone()]
        };
        let original = indexes(&pool);
        let size = original[0].heap_bytes();
        assert!(size > 0);
        assert_eq!(original[1].heap_bytes(), size);
        let bytes = size as u64;
        let stats = pool.series_time_bounds_stats();
        assert_eq!((stats.indexes, stats.created_indexes), (2, 3));
        assert_eq!(
            (stats.heap_bytes, stats.created_bytes),
            (2 * bytes, 3 * bytes)
        );
        assert_eq!(stats.recovered_indexes, 0);
        check_reads(&pool);
        drop(pool);
        let baseline = PageFile::mapped_bytes();
        // The allowance covers exactly one of the two indexes, across tablets.
        let mixed = open(Some(size * 4));
        let stats = mixed.series_time_bounds_stats();
        assert_eq!((stats.recovered_indexes, stats.created_indexes), (2, 0));
        assert_eq!(
            (stats.recovered_bytes, stats.packed_bytes),
            (2 * bytes, 2 * bytes)
        );
        assert_eq!((stats.heap_bytes, stats.paged_bytes), (bytes, bytes));
        assert_eq!((stats.files_created, stats.paged_blocks), (1, 1));
        let packed = indexes(&mixed);
        assert_eq!(
            packed
                .iter()
                .map(SeriesTimeIndex::heap_bytes)
                .sum::<usize>(),
            size
        );
        assert_eq!(packed, original);
        check_reads(&mixed);
        drop(mixed);
        drop(packed);
        assert_eq!(PageFile::mapped_bytes(), baseline);
        let cold = open(Some(size));
        let stats = cold.series_time_bounds_stats();
        assert_eq!((stats.heap_bytes, stats.paged_bytes), (0, 2 * bytes));
        assert_eq!((stats.files_created, stats.paged_blocks), (1, 2));
        assert_eq!((stats.failures, stats.unsupported), (0, 0));
        let paged = indexes(&cold);
        assert!(paged.iter().all(|index| index.heap_bytes() == 0));
        assert_eq!(paged, original);
        check_reads(&cold);
        check_reads(&cold);
        assert_eq!(cold.series_time_bounds_stats(), stats);
        drop(cold);
        drop(paged);
        assert_eq!(PageFile::mapped_bytes(), baseline);
        let reopened = open(None);
        assert_eq!(indexes(&reopened), original);
        let stats = reopened.series_time_bounds_stats();
        assert_eq!(stats.heap_bytes, 2 * bytes);
        assert_eq!((stats.files_created, stats.paged_bytes), (0, 0));
        check_reads(&reopened);
        // V1 has already sealed its decoded indexes when part verification
        // fails. V2 must discard the pending L1 batch on a later bad L0.
        let id = reopened.l0_parts(TabletId(2)).unwrap()[0].part_id;
        drop(reopened);
        let path = tmp.path().join(hourwing_tablet_store::l0_part_filename(id));
        std::fs::write(path, b"truncated").unwrap();
        let result = Pool::open(
            RealFs::default(),
            tmp.path(),
            clock.clone(),
            TabletPoolConfig {
                label_cache_bytes: Some(size),
                ..TabletPoolConfig::default()
            },
        );
        assert!(result.is_err());
        assert_eq!(PageFile::mapped_bytes(), baseline);
    }
}

#[test]
fn maintenance_pages_new_checkpoint_indexes_and_keeps_unsupported_backends_on_heap() {
    let _serial = MAPPINGS.lock();
    fn checkpoint<F: Fs>(mut pool: Pool<F>, paged: bool) {
        seed(&mut pool, TabletId(1), SlotId(0));
        let shared = Mutex::new(pool);
        let mut maintenance = OnlineMaintenance::default();
        let step = maintenance.step(&shared).unwrap();
        assert_eq!(step.checkpoint_parts, 1);
        let pool = shared.lock();
        let l0 = pool.l0_parts(TabletId(1)).unwrap();
        let index = &l0[0].sections[0].series_time_bounds;
        assert!(l0[0].sections[0].series_bitmap.shares_index(index));
        let stats = pool.series_time_bounds_stats();
        assert_eq!((stats.indexes, stats.created_indexes), (1, 1));
        assert_eq!(stats.created_bytes, index.packed_bytes() as u64);
        assert_eq!(stats.heap_bytes, index.heap_bytes() as u64);
        assert_eq!(stats.files_created, u64::from(paged));
        assert_eq!(stats.unsupported, u64::from(!paged));
        assert_eq!(stats.failures, 0);
        assert_eq!(index.heap_bytes() == 0, paged);
        assert_eq!(index.len(), 32);
        assert_eq!(index.iter().count(), 32);
    }
    let clock = Arc::new(SimClock::new(1));
    let config = TabletPoolConfig {
        label_cache_bytes: Some(64),
        ..TabletPoolConfig::default()
    };
    let tmp = tempfile::tempdir().unwrap();
    checkpoint(
        Pool::open(RealFs::default(), tmp.path(), clock.clone(), config).unwrap(),
        true,
    );
    checkpoint(
        Pool::open(CrashFs::new(), "/bounds", clock, config).unwrap(),
        false,
    );
}

#[test]
fn stage2_bounds_multi_round_fd_coalescing_and_budget_red_then_green() {
    let _serial = MAPPINGS.lock();
    let base_snap = PageFile::metrics_snapshot();
    let bounds_before = base_snap.kind(PageKind::Bounds);
    let _fd_guard = DescriptorLimitGuard::new(base_snap.live_fds + 14);

    let tmp = tempfile::tempdir().unwrap();
    let clock = Arc::new(SimClock::new(1));
    let config = TabletPoolConfig {
        label_cache_bytes: Some(128 << 10),
        ..TabletPoolConfig::default()
    };
    let mut pool = Pool::open(RealFs::default(), tmp.path(), clock, config).unwrap();
    pool.enable_catalog_v2();

    let group = ScopeGroupId::SHARED;
    let tablet_count = 4u32;
    let series_per_tablet = 500usize;
    let rounds = 28usize;
    let mut tablet_series: Vec<(TabletId, Vec<SeriesDef>)> =
        Vec::with_capacity(tablet_count as usize);
    for t in 0..tablet_count {
        let tablet = TabletId(u64::from(t + 1));
        let slot = SlotId((t * 128) as u16);
        let slots = SlotRange::new(slot.0, slot.0 + 127).unwrap();
        pool.register_tablet(TabletRegistration::standard(
            group,
            tablet,
            slots,
            EPOCH,
            TabletRole::Primary,
            CoverageManifest::new_full(group, tablet, slots, EPOCH),
        ))
        .unwrap();
        let mut defs = Vec::with_capacity(series_per_tablet);
        for i in 0..series_per_tablet {
            let labels = vec![
                CanonicalLabel::new("__name__", "stage2_bounds_metric").unwrap(),
                CanonicalLabel::new("series", i.to_string()).unwrap(),
                CanonicalLabel::new("tablet", t.to_string()).unwrap(),
            ];
            let (def, _) = pool
                .allocate_series(tablet, SCOPE, slot, labels, OriginSeq::ZERO)
                .unwrap();
            defs.push(def);
        }
        tablet_series.push((tablet, defs));
    }

    let shared = Mutex::new(pool);
    let mut maintenance = OnlineMaintenance::default();
    let bucket_ms = 8 * 86_400_000i64;
    for round in 0..rounds {
        let base_ts = (round as i64 + 1) * bucket_ms;
        let seq = TabletSeq(round as u64 + 1);
        {
            let mut pool = shared.lock();
            let sub_batches = tablet_series
                .iter()
                .map(|(tablet, defs)| {
                    let samples = defs
                        .iter()
                        .enumerate()
                        .map(|(i, def)| {
                            (
                                def.series_id,
                                base_ts + (i as i64) * 200,
                                SampleValue::Float((round * series_per_tablet + i) as f64),
                            )
                        })
                        .collect();
                    TabletWriteSubBatch {
                        tablet_id: *tablet,
                        epoch: EPOCH,
                        scope_id: SCOPE,
                        sub_batch_id: SubBatchId(
                            ((round as u128 + 1) << 32) | u128::from(tablet.0),
                        ),
                        payload_sha256: [(round as u8).wrapping_add(1); 32],
                        series_defs: if round == 0 { defs.clone() } else { Vec::new() },
                        samples,
                        exemplars: Vec::new(),
                    }
                })
                .collect();
            let ack = pool.submit_node_write_batch(NodeWriteBatch { sub_batches });
            assert!(
                ack.results.iter().all(Result::is_ok),
                "round {round} write failed: {ack:?}"
            );
            for (tablet, _) in &tablet_series {
                pool.advance_committed_seq(*tablet, EPOCH, seq).unwrap();
            }
        }
        let wall_ms = base_ts + 200_000;
        maintenance.step_at_wall_ms(&shared, wall_ms).unwrap();
        maintenance
            .step_at_wall_ms(&shared, wall_ms + 1_000)
            .unwrap();
    }

    let after_paging = PageFile::metrics_snapshot().kind(PageKind::Bounds);
    let uncaptured_delta = after_paging.uncaptured_total - bounds_before.uncaptured_total;
    assert_eq!(
        uncaptured_delta, 0,
        "multi-round bounds paging must coalesce FDs instead of exhausting descriptor cap (uncaptured={uncaptured_delta}, captured_fds={})",
        after_paging.captured_fds
    );
    assert!(
        after_paging.captured_fds <= bounds_before.captured_fds + 6,
        "bounds live FDs must stay bounded across {rounds} rounds via SharedPageBatch coalescing/repacking (got {} vs base {})",
        after_paging.captured_fds,
        bounds_before.captured_fds
    );

    // Scan every surviving part's SeriesTimeIndex across all 4 tablets and verify
    // both exact row counts and zero stuck touched_bytes after views drop.
    let mut total_rows = 0usize;
    {
        let pool = shared.lock();
        for (tablet, _) in &tablet_series {
            for part in pool.l0_parts(*tablet).unwrap() {
                for sec in &part.sections {
                    total_rows += sec.series_time_bounds.iter().count();
                }
            }
            for part in pool.l1_parts(*tablet).unwrap() {
                total_rows += part.series_time_bounds.iter().count();
            }
        }
    }
    assert_eq!(
        total_rows,
        tablet_count as usize * rounds * series_per_tablet,
        "every round's series_time_bounds rows must remain intact after coalescing/repacking"
    );

    let after_read = PageFile::metrics_snapshot().kind(PageKind::Bounds);
    assert_eq!(
        after_read.touched_bytes, bounds_before.touched_bytes,
        "cold bounds scans must not leave stuck touched_bytes (after={}, base={})",
        after_read.touched_bytes, bounds_before.touched_bytes
    );
}

#[test]
fn stage2_bounds_cold_reads_use_copy_at_without_pin_or_remap_red_then_green() {
    let _serial = MAPPINGS.lock();
    let tmp = tempfile::tempdir().unwrap();
    let fs = RealFs::default();

    let big_len = 2 * 8192 + 512;
    let big_rows: Vec<SeriesTimeBounds> = (0..big_len)
        .map(|i| {
            let sid = SeriesId::encode(SlotId(3), (i as u64 + 1) * 2).unwrap();
            let base = 1_700_000_000_000i64 + (i as i64) * 15;
            SeriesTimeBounds {
                series_id: sid,
                time_range: TimeRange::inclusive(base, base + 60_000).unwrap(),
            }
        })
        .collect();
    let small_rows: Vec<SeriesTimeBounds> = (0..1024)
        .map(|i| {
            let sid = SeriesId::encode(SlotId(7), (i as u64 + 1) * 2).unwrap();
            let base = 1_700_100_000_000i64 + (i as i64) * 30;
            SeriesTimeBounds {
                series_id: sid,
                time_range: TimeRange::inclusive(base, base + 15_000).unwrap(),
            }
        })
        .collect();

    let big = SeriesTimeIndex::from(big_rows.clone());
    let small = SeriesTimeIndex::from(small_rows.clone());
    let mut big_bmp = SeriesIdBitmap::new();
    for row in &big_rows {
        big_bmp.insert(row.series_id);
    }
    big_bmp.share_index(&big).unwrap();

    let mut batch = SeriesTimeBatch::default();
    for block in 0..big.block_count() {
        batch.push(&big, block);
    }
    for block in 0..small.block_count() {
        batch.push(&small, block);
    }
    batch
        .seal(fs.page_writer(tmp.path()).unwrap().unwrap())
        .unwrap();
    assert_eq!(big.heap_bytes(), 0);
    assert_eq!(small.heap_bytes(), 0);

    let before = PageFile::metrics_snapshot().kind(PageKind::Bounds);

    for _ in 0..32 {
        let view = big.view();
        // 200 ascending hits spanning prefix block 0, prefix block 1, and tail.
        for step in 0..200 {
            let idx = (step * (big_len - 1)) / 199;
            let row = big_rows[idx];
            assert_eq!(view.lookup(row.series_id), Some(row.time_range));
        }
        // 50 ascending interior hole misses.
        for step in 0..50 {
            let idx = (step * (big_len - 1)) / 49;
            let hole = SeriesId(big_rows[idx].series_id.0 + 1);
            assert_eq!(view.lookup(hole), None);
        }
        assert_eq!(view.iter().count(), big_len);
        drop(view);

        assert!(big_bmp.contains(big_rows[4096].series_id));
        assert!(!big_bmp.contains(SeriesId(big_rows[4096].series_id.0 + 1)));
        let slot_bounds = big.slot_local_bounds();
        assert!(slot_bounds.may_contain(big_rows[0].series_id));
        assert!(slot_bounds.may_contain(big_rows[big_len - 1].series_id));

        let small_view = small.view();
        assert!(small_view.iter().eq(small_rows.iter().copied()));
        drop(small_view);
    }

    let after = PageFile::metrics_snapshot().kind(PageKind::Bounds);
    let pin_as_ref = after.pin_from_as_ref_total - before.pin_from_as_ref_total;
    let remap_ok = after.retire_remap_ok_total - before.retire_remap_ok_total;
    let copy_at_ok = after.copy_at_ok_total - before.copy_at_ok_total;

    assert_eq!(
        pin_as_ref, 0,
        "cold SeriesTimeIndex reads must avoid pin_from_as_ref (got {pin_as_ref})"
    );
    assert_eq!(
        remap_ok, 0,
        "cold SeriesTimeIndex reads must avoid Darwin remap_ok churn (got {remap_ok})"
    );
    assert!(
        copy_at_ok > 0,
        "cold SeriesTimeIndex reads must be served via positional copy_at"
    );
    assert_eq!(
        after.touched_bytes, before.touched_bytes,
        "cold SeriesTimeIndex reads must leave bounds touched_bytes at baseline"
    );
    assert!(
        copy_at_ok < 25_000,
        "chunked copy_at must avoid per-row syscall explosion across >1.1M row reads (got {copy_at_ok})"
    );
}
