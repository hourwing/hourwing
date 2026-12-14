// SPDX-License-Identifier: Apache-2.0
//! Storage operations behind interim WAL replicas: an interim secondary copies history in
//! bounded slices whose part files are written outside the pool, a returning replica keeps
//! the prefix it shares with the primary, and a primary replicates its uncommitted tail to the
//! secondary of a newer epoch.

use hourwing_faultfs::{CrashFs, CrashLimits, Fs, RealFs};
use hourwing_tablet_contract::{
    CanonicalLabel, CommittedReadView, ContractError, CoverageManifest, Epoch, EpochSeqSpan,
    LineageHistory, LogicalSliceSelector, NodeId, NodeReplicateBatch, NodeWriteBatch, OriginSeq,
    ReadWatermark, SampleValue, ScopeGroupId, ScopeId, SeqRange, SimClock, SlotId, SlotRange,
    SubBatchId, TabletId, TabletRegistration, TabletReplicateFrame, TabletRole, TabletSeq,
    TabletStorageEngine, TabletWriteSubBatch, TimeRange, DEFAULT_RETRY_LEDGER_TTL_MS,
};
use hourwing_tablet_store::{
    CatalogChange, OnlineMaintenance, PersistentTabletPool, Rejoin, RoleChange, TabletPoolConfig,
};
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

const TID: TabletId = TabletId(1);
const GROUP: ScopeGroupId = ScopeGroupId::SHARED;
const SCOPE: ScopeId = ScopeId(2);

fn slots() -> SlotRange {
    SlotRange::new(0, 127).unwrap()
}

type Pool = PersistentTabletPool<CrashFs, SimClock>;

fn open(fs: &CrashFs, root: &str, clock: &Arc<SimClock>) -> Pool {
    PersistentTabletPool::open(fs.clone(), root, clock.clone(), TabletPoolConfig::default())
        .unwrap()
}

fn primary(fs: &CrashFs, root: &str, clock: &Arc<SimClock>) -> Pool {
    let mut pool = open(fs, root, clock);
    pool.enable_catalog_v2();
    pool.register_tablet(TabletRegistration::standard(
        GROUP,
        TID,
        slots(),
        Epoch(1),
        TabletRole::Primary,
        CoverageManifest::new_full(GROUP, TID, slots(), Epoch(1)),
    ))
    .unwrap();
    pool
}

/// Writes one sub-batch of `series` samples at `ts` (one per series) and commits it when asked.
fn write(pool: &mut Pool, epoch: Epoch, round: u64, series: u64, ts: i64, commit: bool) {
    let mut defs = Vec::new();
    let mut samples = Vec::new();
    for i in 0..series {
        let labels = vec![
            CanonicalLabel::new("__name__", "interim").unwrap(),
            CanonicalLabel::new("id", i.to_string()).unwrap(),
        ];
        let (def, new) = pool
            .allocate_series(TID, SCOPE, SlotId(1), labels, OriginSeq::ZERO)
            .unwrap();
        if new {
            defs.push(def.clone());
        }
        samples.push((
            def.series_id,
            ts,
            SampleValue::Float((round * 1000 + i) as f64),
        ));
    }
    let outcome = pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TID,
            epoch,
            scope_id: SCOPE,
            sub_batch_id: SubBatchId(u128::from(round)),
            payload_sha256: [round as u8; 32],
            series_defs: defs,
            samples,
            exemplars: Vec::new(),
        }],
    });
    assert!(outcome.results.iter().all(Result::is_ok), "{outcome:?}");
    if commit {
        let durable = pool.tablet_fence_state(TID).unwrap().durable_seq;
        pool.advance_committed_seq(TID, epoch, durable).unwrap();
    }
}

/// Every visible `(series, timestamp, value)` of the scope at `watermark`.
fn rows(pool: &Pool, watermark: ReadWatermark) -> BTreeMap<(u64, i64), String> {
    let view = pool.open_read_view(TID, SCOPE, watermark).unwrap();
    let all = TimeRange::inclusive(i64::MIN + 1, i64::MAX - 1).unwrap();
    let mut out = BTreeMap::new();
    for def in view.visible_series() {
        for sample in view.query_series_samples(def.series_id, all).unwrap() {
            out.insert(
                (def.series_id.0, sample.timestamp_ms),
                format!("{:?}", sample.value),
            );
        }
    }
    out
}

/// Copies one planned slice of the target's first pending range from `source`.
fn copy_one_slice(source: &Pool, target: &mut Pool, epoch: Epoch, max_rows: u64) -> bool {
    let cov = target.tablet_coverage(TID).unwrap().clone();
    let (Some(first), Some(last)) = (
        cov.pending_seq_ranges().first(),
        cov.pending_seq_ranges().last(),
    ) else {
        return false;
    };
    let seqs = SeqRange::new(first.start, last.end_inclusive).unwrap();
    let pending = cov
        .pending_time_ranges()
        .first()
        .copied()
        .unwrap_or(CoverageManifest::ALL_TIME);
    let window = source
        .plan_slice_window(TID, seqs, pending, max_rows)
        .unwrap();
    assert_eq!(window.min_ts, pending.min_ts);
    let export = source
        .prepare_slice_export(&LogicalSliceSelector {
            scope_group: GROUP,
            tablet_id: TID,
            slot_range: slots(),
            scope_filter: None,
            seq_range: seqs,
            time_range: window,
        })
        .unwrap();
    let (header, chunks) = export.run(usize::MAX).unwrap().unwrap();
    let writer = target.slice_part_writer(TID, epoch, &chunks).unwrap();
    let staged = writer.write(&header, &chunks).unwrap();
    target
        .install_staged_slice(&header, &chunks, staged)
        .unwrap();
    true
}

fn enroll_backfill<F: Fs>(
    source: &Pool,
    target: &mut PersistentTabletPool<F, SimClock>,
    epoch: Epoch,
) -> LogicalSliceSelector {
    let enrollment = source.export_enrollment(TID, Epoch(1)).unwrap();
    let cut = enrollment.cut;
    target.enable_catalog_v2();
    target
        .register_tablet(TabletRegistration::backfilling_secondary(
            GROUP,
            TID,
            slots(),
            epoch,
            cut,
            enrollment.max_local_by_slot,
            CoverageManifest::new_enrolling_with_backfill(
                GROUP,
                TID,
                slots(),
                epoch,
                cut,
                Some(CoverageManifest::ALL_TIME),
                NodeId(1),
            )
            .unwrap(),
        ))
        .unwrap();
    LogicalSliceSelector {
        scope_group: GROUP,
        tablet_id: TID,
        slot_range: slots(),
        scope_filter: None,
        seq_range: SeqRange::new(TabletSeq::FIRST, cut).unwrap(),
        time_range: CoverageManifest::ALL_TIME,
    }
}

#[test]
fn backfilled_replica_pages_without_a_foreground_write_or_restart() {
    let clock = Arc::new(SimClock::new(5_000_000));
    let disk = CrashFs::with_limits(CrashLimits {
        max_file_bytes: 512 * 1024,
        ..CrashLimits::default()
    });
    let mut source = primary(&disk, "/origin", &clock);
    write(&mut source, Epoch(1), 1, 2048, 123, true);

    // Use a real page writer and the smallest maintenance threshold.
    let temp = tempfile::tempdir().unwrap();
    let config = TabletPoolConfig {
        label_cache_bytes: Some(256 * 1024),
        ..TabletPoolConfig::default()
    };
    let mut target =
        PersistentTabletPool::open(RealFs::default(), temp.path(), clock, config).unwrap();
    let epoch = Epoch(2);
    let selector = enroll_backfill(&source, &mut target, epoch);
    let install = |target: &mut PersistentTabletPool<RealFs, SimClock>| {
        let cursor = target.tablet_coverage(TID).unwrap().backfill_cursor();
        let (header, chunks, more) = source
            .prepare_slice_export(&selector)
            .unwrap()
            .run_page(768, usize::MAX, cursor.map(|c| c.after))
            .unwrap();
        let staged = target
            .slice_part_writer(TID, epoch, &chunks)
            .unwrap()
            .write_backfill_page(&header, &chunks, cursor, more)
            .unwrap();
        target
            .install_backfill_page(&header, &chunks, staged, cursor, more)
            .unwrap()
            .fully_caught_up
    };
    assert!(!install(&mut target));
    let pinned = target.series_directories().pop().unwrap();
    assert!(pinned.page_plan(768).is_some());
    assert!(!install(&mut target));
    assert_eq!(pinned.len(), 768);
    assert_eq!(target.series_directories()[0].len(), 1536);
    drop(pinned);

    // The final publish can now fold both the deferred page and its own definitions.
    assert!(install(&mut target));
    assert!(target.series_directories()[0].page_plan(2048).is_some());
    let shared = Mutex::new(target);
    OnlineMaintenance::default().step(&shared).unwrap();
    let target = shared.into_inner();
    assert_eq!(target.identity_page_stats(), (2048, 0, 0));
    assert!(target.series_directories()[0]
        .all_defs()
        .eq(source.series_directories()[0].all_defs()));
}

#[test]
fn byte_limited_backfill_resumes_inside_one_timestamp_without_claiming_coverage() {
    let clock = Arc::new(SimClock::new(5_000_000));
    let mut source = primary(&CrashFs::new(), "/origin", &clock);
    write(&mut source, Epoch(1), 1, 64, 123, true);
    write(&mut source, Epoch(1), 2, 32, 123, true);
    let epoch = Epoch(2);
    let mut disk = CrashFs::new();
    let mut target = open(&disk, "/paged", &clock);
    let selector = enroll_backfill(&source, &mut target, epoch);
    let cut = selector.seq_range.end_inclusive;
    assert!(source
        .prepare_slice_export(&selector)
        .unwrap()
        .run_page(100, 8, None)
        .is_err());
    let mut total = 0;
    loop {
        let cursor = target.tablet_coverage(TID).unwrap().backfill_cursor();
        let (header, chunks, more) = source
            .prepare_slice_export(&selector)
            .unwrap()
            .run_page(100, 800, cursor.map(|value| value.after))
            .unwrap();
        let encoded = hourwing_tablet_store::encode_logical_slice(&header, &chunks);
        assert!(encoded.len() <= 800);
        let (header, chunks) = hourwing_tablet_store::decode_logical_slice(&encoded).unwrap();
        total += chunks
            .iter()
            .map(|chunk| chunk.samples.len())
            .sum::<usize>();
        assert!(total <= 64 + 32);
        let staged = target
            .slice_part_writer(TID, epoch, &chunks)
            .unwrap()
            .write_backfill_page(&header, &chunks, cursor, more)
            .unwrap();
        let milestone = target
            .install_backfill_page(&header, &chunks, staged, cursor, more)
            .unwrap();
        assert_eq!(milestone.fully_caught_up, !more);
        if !more {
            assert!(cursor.is_some());
            break;
        }
        let next = target
            .tablet_coverage(TID)
            .unwrap()
            .backfill_cursor()
            .unwrap();
        drop(target);
        disk = disk.crash_image().recover();
        target = open(&disk, "/paged", &clock);
        let coverage = target.tablet_coverage(TID).unwrap();
        assert_eq!(coverage.backfill_cursor(), Some(next));
        assert!(coverage
            .require_local_query_complete(cut, TimeRange::inclusive(123, 123).unwrap())
            .is_err());
    }
    assert_eq!(total, 64 + 32);
    let first = ReadWatermark::new(Epoch(1), TabletSeq(1));
    assert_eq!(rows(&target, first), rows(&source, first));
    assert_eq!(rows(&target, first).len(), 64);
    assert_eq!(
        rows(&target, ReadWatermark::new(epoch, cut)),
        rows(&source, ReadWatermark::new(Epoch(1), cut))
    );
}

#[test]
fn retention_between_pages_allows_an_authenticated_empty_end_only() {
    let clock = Arc::new(SimClock::new(5_000_000));
    let mut source = PersistentTabletPool::open(
        CrashFs::new(),
        "/origin",
        clock.clone(),
        TabletPoolConfig {
            retention_period_ms: Some(60_000),
            ..TabletPoolConfig::default()
        },
    )
    .unwrap();
    source.enable_catalog_v2();
    source
        .register_tablet(TabletRegistration::standard(
            GROUP,
            TID,
            slots(),
            Epoch(1),
            TabletRole::Primary,
            CoverageManifest::new_full(GROUP, TID, slots(), Epoch(1)),
        ))
        .unwrap();
    let timestamp = 1_700_000_000_000;
    write(&mut source, Epoch(1), 1, 8, timestamp, true);
    let shared = Mutex::new(source);
    let mut worker = OnlineMaintenance::default();
    let stats = worker.step_at_wall_ms(&shared, timestamp + 1_000).unwrap();
    assert_eq!(stats.checkpoint_parts, 1);
    let epoch = Epoch(2);
    let disk = CrashFs::new();
    let mut target = open(&disk, "/paged", &clock);
    let selector = enroll_backfill(&shared.lock(), &mut target, epoch);
    let (header, chunks, more) = shared
        .lock()
        .prepare_slice_export(&selector)
        .unwrap()
        .run_page(3, usize::MAX, None)
        .unwrap();
    assert!(more);
    let staged = target
        .slice_part_writer(TID, epoch, &chunks)
        .unwrap()
        .write_backfill_page(&header, &chunks, None, more)
        .unwrap();
    assert!(
        !target
            .install_backfill_page(&header, &chunks, staged, None, more)
            .unwrap()
            .fully_caught_up
    );
    let cursor = target
        .tablet_coverage(TID)
        .unwrap()
        .backfill_cursor()
        .unwrap();
    assert_eq!(
        worker
            .step_at_wall_ms(&shared, timestamp + 120_000)
            .unwrap()
            .expired_l0_parts,
        1
    );
    let (end, empty, more) = shared
        .lock()
        .prepare_slice_export(&selector)
        .unwrap()
        .run_page(3, usize::MAX, Some(cursor.after))
        .unwrap();
    assert!(!more && empty.is_empty());
    for (position, continuation) in [(None, false), (Some(cursor), true)] {
        assert!(target
            .slice_part_writer(TID, epoch, &empty)
            .unwrap()
            .write_backfill_page(&end, &empty, position, continuation)
            .is_err());
    }
    let staged = target
        .slice_part_writer(TID, epoch, &empty)
        .unwrap()
        .write_backfill_page(&end, &empty, Some(cursor), false)
        .unwrap();
    assert!(
        target
            .install_backfill_page(&end, &empty, staged, Some(cursor), false)
            .unwrap()
            .fully_caught_up
    );
    drop(target);
    let recovered = open(&disk.crash_image().recover(), "/paged", &clock);
    let coverage = recovered.tablet_coverage(TID).unwrap();
    assert!(coverage.is_fully_caught_up());
    assert!(coverage.backfill_cursor().is_none());
    assert_eq!(
        rows(&recovered, ReadWatermark::new(epoch, TabletSeq(1))).len(),
        3
    );
}

#[test]
fn interim_secondary_copies_history_in_planned_slices_and_resumes_after_reopen() {
    let clock = Arc::new(SimClock::new(5_000_000));
    let source_fs = CrashFs::new();
    let mut source = primary(&source_fs, "/source", &clock);
    for round in 1..=6u64 {
        write(&mut source, Epoch(1), round, 8, round as i64 * 60_000, true);
        if round == 3 {
            // Part of the history lives in a checkpointed part, the rest in staging.
            let shared = Mutex::new(source);
            OnlineMaintenance::default().step(&shared).unwrap();
            source = shared.into_inner();
        }
    }
    let cut = source.tablet_fence_state(TID).unwrap().committed_seq;
    let enrollment = source.export_enrollment(TID, Epoch(1)).unwrap();
    assert_eq!(enrollment.cut, cut);

    let fs = CrashFs::new();
    let epoch = Epoch(2);
    let mut target = open(&fs, "/interim", &clock);
    target.enable_catalog_v2();
    target
        .register_tablet(
            TabletRegistration::backfilling_secondary(
                GROUP,
                TID,
                slots(),
                epoch,
                cut,
                enrollment.max_local_by_slot.clone(),
                CoverageManifest::new_enrolling_with_backfill(
                    GROUP,
                    TID,
                    slots(),
                    epoch,
                    cut,
                    Some(CoverageManifest::ALL_TIME),
                    NodeId(1),
                )
                .unwrap(),
            )
            .with_retry_ledger(enrollment.retry_ledger.clone()),
        )
        .unwrap();
    assert!(!target.tablet_coverage(TID).unwrap().is_fully_caught_up());

    // The slot maxima are already current, but this allocator has no labels yet.
    let stale = target.promotion_seed(TID).unwrap().build().unwrap();
    // Two slices of at most 20 rows each, then a restart, then the rest.
    assert!(copy_one_slice(&source, &mut target, epoch, 20));
    assert!(copy_one_slice(&source, &mut target, epoch, 20));
    assert!(!target.tablet_coverage(TID).unwrap().is_fully_caught_up());
    drop(target);
    let fs = fs.crash_image().recover();
    let mut target = open(&fs, "/interim", &clock);
    let mut slices = 2;
    while copy_one_slice(&source, &mut target, epoch, 20) {
        slices += 1;
        assert!(slices < 20, "backfill does not converge");
    }
    assert!(slices >= 3, "48 rows in slices of 20 take at least three");
    let cov = target.tablet_coverage(TID).unwrap();
    assert!(cov.is_fully_caught_up(), "{cov:?}");
    assert_eq!(
        rows(&target, ReadWatermark::new(epoch, cut)),
        rows(&source, ReadWatermark::new(Epoch(1), cut))
    );
    assert_eq!(rows(&target, ReadWatermark::new(epoch, cut)).len(), 48);

    // Every slice is durable: a crash right after the last install loses nothing, and the
    // reopened pool removes no part file it references.
    let parts_before = part_files(&fs, "/interim");
    drop(target);
    let fs = fs.crash_image().recover();
    let mut target = open(&fs, "/interim", &clock);
    assert_eq!(part_files(&fs, "/interim"), parts_before);
    assert_eq!(rows(&target, ReadWatermark::new(epoch, cut)).len(), 48);
    target
        .apply_prepared_role_changes(
            &[RoleChange::Promote(TID, Epoch(3))],
            BTreeMap::from([(TID, stale)]),
        )
        .unwrap()
        .pop()
        .unwrap()
        .unwrap();
    for id in 0..8 {
        let labels = vec![
            CanonicalLabel::new("__name__", "interim").unwrap(),
            CanonicalLabel::new("id", id.to_string()).unwrap(),
        ];
        let (definition, is_new) = target
            .allocate_series(TID, SCOPE, SlotId(1), labels, OriginSeq::ZERO)
            .unwrap();
        assert!(!is_new, "a stale preparation must not allocate a second ID");
        assert_eq!(definition.series_id.local(), id + 1);
    }
}

fn part_files(fs: &CrashFs, root: &str) -> Vec<String> {
    let mut names: Vec<String> = fs
        .read_dir(Path::new(root))
        .unwrap()
        .into_iter()
        .filter_map(|e| e.path.file_name()?.to_str().map(str::to_owned))
        .filter(|n| n.ends_with(".part"))
        .collect();
    names.sort();
    names
}

#[test]
fn clean_handoff_keeps_the_wal_until_checkpoint_and_replays_each_receipt() {
    let clock = Arc::new(SimClock::new(5_000_000));
    for uncommitted_tail in [false, true] {
        let fs = CrashFs::new();
        let mut pool = primary(&fs, "/handoff", &clock);
        write(&mut pool, Epoch(1), 1, 3, 1000, true);
        write(&mut pool, Epoch(1), 2, 4, 2000, true);
        let expected = rows(&pool, ReadWatermark::new(Epoch(1), TabletSeq(2)));
        let enrollment = pool.export_enrollment(TID, Epoch(1)).unwrap();
        if uncommitted_tail {
            write(&mut pool, Epoch(1), 3, 5, 3000, false);
        }
        let manifest = pool.manifest_seq();
        let result = pool
            .apply_catalog_changes(vec![CatalogChange::Enroll {
                rejoin: Some(Box::new(Rejoin {
                    epoch: Epoch(2),
                    cut: enrollment.cut,
                    authoritative: enrollment.lineage,
                    max_local_by_slot: enrollment.max_local_by_slot,
                    retry_ledger: enrollment.retry_ledger,
                    source: NodeId(2),
                })),
                fresh: Box::new(TabletRegistration::standard(
                    GROUP,
                    TID,
                    slots(),
                    Epoch(2),
                    TabletRole::Secondary,
                    CoverageManifest::new_full(GROUP, TID, slots(), Epoch(2)),
                )),
            }])
            .unwrap();
        assert!(matches!(result.as_slice(), [Ok(true)]));
        assert_eq!(pool.manifest_seq(), manifest + 1);
        let check = |pool: &Pool| {
            let fence = pool.tablet_fence_state(TID).unwrap();
            assert_eq!(fence.role, TabletRole::Secondary);
            assert_eq!(
                (fence.durable_seq, fence.committed_seq),
                (TabletSeq(2), TabletSeq(2))
            );
            assert_eq!(
                fence.checkpoint_cut_seq,
                if uncommitted_tail {
                    TabletSeq(2)
                } else {
                    TabletSeq::ZERO
                }
            );
            assert!(pool.tablet_coverage(TID).unwrap().is_fully_caught_up());
            assert_eq!(
                rows(pool, ReadWatermark::new(Epoch(2), TabletSeq(2))),
                expected
            );
        };
        check(&pool);
        drop(pool);
        let recovered = fs.crash_image().recover();
        let mut reopened = open(&recovered, "/handoff", &clock);
        check(&reopened);
        let prepared = reopened.promotion_seed(TID).unwrap().build().unwrap();
        reopened
            .apply_prepared_role_changes(
                &[RoleChange::Promote(TID, Epoch(3))],
                BTreeMap::from([(TID, prepared)]),
            )
            .unwrap()
            .pop()
            .unwrap()
            .unwrap();
        for round in 1..=3 {
            assert_eq!(
                reopened.is_durable_retry(
                    TID,
                    SCOPE,
                    SubBatchId(round),
                    &[round as u8; 32],
                    Epoch(3)
                ),
                round <= 2
            );
        }
        write(&mut reopened, Epoch(3), 4, 4, 4000, true);
        drop(reopened);
        let replayed = open(&recovered.crash_image().recover(), "/handoff", &clock);
        let visible = rows(&replayed, ReadWatermark::new(Epoch(3), TabletSeq(3)));
        assert_eq!(visible.len(), expected.len() + 4);
        assert!(expected
            .iter()
            .all(|(key, value)| visible.get(key) == Some(value)));
    }
}

#[test]
fn retained_secondary_rejoins_across_a_stale_cut_and_resumes_after_restart() {
    let clock = Arc::new(SimClock::new(5_000_000));
    let mut source = primary(&CrashFs::new(), "/source", &clock);
    write(&mut source, Epoch(1), 1, 2, 1000, false);
    source.advance_incumbent_epoch(TID, Epoch(2)).unwrap();
    for round in 2..=5 {
        // The last frame introduces a series that must not survive clipping to the cut.
        let series = if round == 5 { 3 } else { 2 };
        write(
            &mut source,
            Epoch(2),
            round,
            series,
            round as i64 * 1000,
            false,
        );
    }
    let frames = source.pending_primary_replication(TID, Epoch(2)).unwrap();
    let cut = TabletSeq(4);
    source.advance_committed_seq(TID, Epoch(2), cut).unwrap();
    let epoch = Epoch(4);
    source.advance_incumbent_epoch(TID, epoch).unwrap();
    let enrollment = source.export_enrollment(TID, epoch).unwrap();
    assert_eq!(enrollment.cut, cut);
    let first = EpochSeqSpan::new(Epoch(1), TabletSeq::FIRST, TabletSeq(1)).unwrap();
    assert_eq!(
        enrollment.lineage.spans(),
        [
            first,
            EpochSeqSpan::new(Epoch(2), TabletSeq(2), TabletSeq(5)).unwrap()
        ]
    );

    // Exactly at the cut, a shared tail past it (with and without a commit), and a
    // nonempty gap. In the last case the same epoch crosses both ends of (keep, cut].
    for (received, committed) in [(4, 4), (5, 3), (5, 5), (2, 2)] {
        let fs = CrashFs::new();
        let mut target = open(&fs, "/retained", &clock);
        target.enable_catalog_v2();
        register(&mut target, TID.0, TabletRole::Secondary);
        target.advance_incumbent_epoch(TID, Epoch(2)).unwrap();
        let mut batch = NodeReplicateBatch {
            frames: frames[..received].to_vec(),
        };
        for frame in &mut batch.frames {
            frame.piggybacked_committed_seq = frame.tablet_seq.min(TabletSeq(committed));
        }
        let ack = target.apply_node_replicate_batch(batch);
        assert_eq!(ack.results.len(), received);
        assert!(ack.results.iter().all(Result::is_ok), "{ack:?}");
        target
            .apply_role_changes(&[RoleChange::Retain(TID, Epoch(3))])
            .unwrap()
            .pop()
            .unwrap()
            .unwrap();
        assert_eq!(
            target.tablet_fence_state(TID).unwrap().role,
            TabletRole::RetainedSource
        );

        let fresh = TabletRegistration::backfilling_secondary(
            GROUP,
            TID,
            slots(),
            epoch,
            cut,
            enrollment.max_local_by_slot.clone(),
            CoverageManifest::new_enrolling_with_backfill(
                GROUP,
                TID,
                slots(),
                epoch,
                cut,
                Some(CoverageManifest::ALL_TIME),
                NodeId(1),
            )
            .unwrap(),
        )
        .with_retry_ledger(enrollment.retry_ledger.clone());
        let report = target
            .apply_catalog_changes_with_report(vec![CatalogChange::Enroll {
                rejoin: Some(Box::new(Rejoin {
                    epoch,
                    cut,
                    authoritative: enrollment.lineage.clone(),
                    max_local_by_slot: enrollment.max_local_by_slot.clone(),
                    retry_ledger: enrollment.retry_ledger.clone(),
                    source: NodeId(1),
                })),
                fresh: Box::new(fresh),
            }])
            .unwrap()
            .pop()
            .unwrap()
            .unwrap();
        let keep = TabletSeq(received as u64).min(cut);
        assert_eq!(report.previous_prefix, TabletSeq(committed));
        assert_eq!(report.kept_through, Some(keep));
        assert_eq!(report.kept_prefix, keep);
        let expected = rows(&source, ReadWatermark::new(epoch, keep));
        assert_eq!(expected.len(), keep.0 as usize * 2);
        let check = |pool: &Pool| {
            let fence = pool.tablet_fence_state(TID).unwrap();
            assert_eq!(fence.role, TabletRole::Secondary);
            assert_eq!((fence.installed_epoch, fence.fenced_epoch), (epoch, epoch));
            assert_eq!(
                (
                    fence.committed_seq,
                    fence.durable_seq,
                    fence.checkpoint_cut_seq
                ),
                (cut, cut, cut)
            );
            assert_eq!(fence.lineage.base_seq(), TabletSeq::ZERO);
            assert_eq!(
                fence.lineage.spans(),
                [
                    first,
                    EpochSeqSpan::new(Epoch(2), TabletSeq(2), cut).unwrap()
                ]
            );
            let cov = pool.tablet_coverage(TID).unwrap();
            assert_eq!(cov.committed_seq, cut);
            assert_eq!(
                cov.covered_seqs(),
                [SeqRange::new(TabletSeq::FIRST, keep).unwrap()]
            );
            assert_eq!(cov.is_fully_caught_up(), keep == cut);
            if keep < cut {
                assert_eq!(
                    cov.pending_seq_ranges(),
                    [SeqRange::new(keep.checked_next().unwrap(), cut).unwrap()]
                );
            }
            assert_eq!(pool.series_directories().pop().unwrap().len(), 2);
            assert_eq!(rows(pool, ReadWatermark::new(epoch, cut)), expected);
        };
        check(&target);
        drop(target);
        let recovered = fs.crash_image().recover();
        let mut target = open(&recovered, "/retained", &clock);
        check(&target);
        assert_eq!(copy_one_slice(&source, &mut target, epoch, 64), keep < cut);
        assert!(target.tablet_coverage(TID).unwrap().is_fully_caught_up());
        let wm = ReadWatermark::new(epoch, cut);
        assert_eq!(rows(&target, wm), rows(&source, wm));

        // The clipped frame must still be accepted at cut + 1 with its original epoch.
        let tail = source.pending_primary_replication(TID, epoch).unwrap();
        let ack = target.apply_node_replicate_batch(NodeReplicateBatch { frames: tail });
        assert!(matches!(ack.results.as_slice(), [Ok(_)]), "{ack:?}");
        drop(target);
        let replayed = open(&recovered.crash_image().recover(), "/retained", &clock);
        assert_eq!(
            replayed.tablet_fence_state(TID).unwrap().lineage,
            enrollment.lineage
        );
        assert_eq!(rows(&replayed, wm), rows(&source, wm));
        assert_eq!(
            rows(&replayed, ReadWatermark::new(epoch, TabletSeq(5))).len(),
            11
        );
    }
}

#[test]
fn rejoin_checks_committed_overlap_and_rejects_invalid_splices_before_publication() {
    let clock = Arc::new(SimClock::new(5_000_000));
    let fs = CrashFs::new();
    let mut pool = primary(&fs, "/overlap", &clock);
    write(&mut pool, Epoch(1), 1, 2, 1000, true);
    write(&mut pool, Epoch(1), 2, 2, 2000, true);
    pool.advance_incumbent_epoch(TID, Epoch(2)).unwrap();
    write(&mut pool, Epoch(2), 3, 2, 3000, true);
    let before = pool.tablet_fence_state(TID).unwrap().clone();
    let manifest = pool.manifest_seq();
    let wm = ReadWatermark::new(Epoch(2), TabletSeq(3));
    let expected = rows(&pool, wm);
    let mut rejoin = Rejoin {
        epoch: Epoch(3),
        cut: TabletSeq(3),
        // Both endpoints agree, but sequence 2 came from a different epoch.
        authoritative: LineageHistory::from_spans(
            TabletSeq::ZERO,
            vec![
                EpochSeqSpan::new(Epoch(1), TabletSeq(1), TabletSeq(1)).unwrap(),
                EpochSeqSpan::new(Epoch(2), TabletSeq(2), TabletSeq(4)).unwrap(),
            ],
        )
        .unwrap(),
        max_local_by_slot: BTreeMap::new(),
        retry_ledger: Vec::new(),
        source: NodeId(1),
    };
    assert!(!pool.rejoin_secondary(TID, &rejoin).unwrap());

    // Agreement through cut does not waive the remaining enrollment checks.
    rejoin.authoritative = before.lineage.clone();
    rejoin
        .authoritative
        .record_seq(Epoch(2), TabletSeq(4))
        .unwrap();
    rejoin.max_local_by_slot.insert(SlotId(128), 1);
    assert!(matches!(
        pool.rejoin_secondary(TID, &rejoin),
        Err(ContractError::SlotOutOfRange { .. })
    ));
    rejoin.max_local_by_slot.clear();

    // A missing suffix requires fresh enrollment. A backwards epoch at the
    // boundary and an origin from a future epoch are invalid histories.
    rejoin.cut = TabletSeq(5);
    assert!(!pool.rejoin_secondary(TID, &rejoin).unwrap());
    for origin in [Epoch(1), Epoch(4)] {
        rejoin.authoritative = LineageHistory::from_spans(
            TabletSeq(3),
            vec![EpochSeqSpan::new(origin, TabletSeq(4), TabletSeq(6)).unwrap()],
        )
        .unwrap();
        assert!(matches!(
            pool.rejoin_secondary(TID, &rejoin),
            Err(ContractError::InvalidArgument(_))
        ));
    }
    assert_eq!(pool.manifest_seq(), manifest);
    assert_eq!(pool.tablet_fence_state(TID).unwrap(), &before);
    assert_eq!(rows(&pool, wm), expected);
    drop(pool);
    let reopened = open(&fs.crash_image().recover(), "/overlap", &clock);
    assert_eq!(reopened.tablet_fence_state(TID).unwrap(), &before);
    assert_eq!(rows(&reopened, wm), expected);
}

#[test]
fn rejoin_handles_the_last_sequence_without_advancing_past_it() {
    let clock = Arc::new(SimClock::new(5_000_000));
    let fs = CrashFs::new();
    let mut pool = primary(&fs, "/limit", &clock);
    let last = TabletSeq(u64::MAX);
    let span = EpochSeqSpan::new(Epoch(1), TabletSeq::FIRST, last).unwrap();
    let authoritative = LineageHistory::from_spans(TabletSeq::ZERO, vec![span]).unwrap();
    // A gap ending just before MAX, a one-sequence gap, then an empty one.
    // The pending history is metadata only, and must never count as covered.
    for (epoch, cut) in [(2, TabletSeq(u64::MAX - 1)), (3, last), (4, last)] {
        assert!(pool
            .rejoin_secondary(
                TID,
                &Rejoin {
                    epoch: Epoch(epoch),
                    cut,
                    authoritative: authoritative.clone(),
                    max_local_by_slot: BTreeMap::new(),
                    retry_ledger: Vec::new(),
                    source: NodeId(1),
                }
            )
            .unwrap());
        let fence = pool.tablet_fence_state(TID).unwrap();
        assert_eq!(
            fence.lineage.spans(),
            [EpochSeqSpan {
                end_seq: cut,
                ..span
            }]
        );
        assert_eq!(fence.durable_seq, cut);
        let coverage = pool.tablet_coverage(TID).unwrap();
        assert!(coverage.covered_seqs().is_empty());
        assert_eq!(
            coverage.pending_seq_ranges(),
            [SeqRange::new(TabletSeq::FIRST, cut).unwrap()]
        );
    }
    drop(pool);
    let reopened = open(&fs.crash_image().recover(), "/limit", &clock);
    assert_eq!(
        reopened.tablet_fence_state(TID).unwrap().lineage,
        authoritative
    );
    assert_eq!(
        reopened.tablet_coverage(TID).unwrap().pending_seq_ranges(),
        [SeqRange::new(TabletSeq::FIRST, last).unwrap()]
    );
}

#[test]
fn rejoin_keeps_the_shared_prefix_and_drops_an_unacknowledged_tail() {
    let clock = Arc::new(SimClock::new(5_000_000));
    let config = TabletPoolConfig {
        label_cache_bytes: Some(256 * 1024),
        ..TabletPoolConfig::default()
    };
    for tail_shared in [false, true] {
        let fs = CrashFs::new();
        let mut old = Pool::open(fs.clone(), "/old", clock.clone(), config).unwrap();
        old.enable_catalog_v2();
        register(&mut old, TID.0, TabletRole::Primary);
        for round in 1..=3u64 {
            write(&mut old, Epoch(1), round, 2, round as i64 * 1000, true);
        }
        // The third series exists only in the unacknowledged tail.
        write(&mut old, Epoch(1), 4, 3, 4000, false);
        let pinned = old.series_directories().pop().unwrap();
        let tail = pinned
            .all_defs()
            .find(|def| def.first_origin.tablet_seq == 4)
            .unwrap();
        let fence = old.tablet_fence_state(TID).unwrap().clone();
        assert_eq!(
            (fence.committed_seq, fence.durable_seq),
            (TabletSeq(3), TabletSeq(4))
        );

        // The node is fenced out and kept as a read-only donor clamped at its commit point.
        old.fence_tablet(TID, Epoch(2)).unwrap();
        old.mark_retained_source(TID, Some(ReadWatermark::new(Epoch(1), TabletSeq(3))))
            .unwrap();

        // The authoritative primary either holds seq 4 from epoch 1 too (it reached the old
        // secondary before the failover) or assigned seq 4 again at epoch 2.
        let tail_epoch = if tail_shared { Epoch(1) } else { Epoch(2) };
        let mut spans = vec![EpochSeqSpan::new(Epoch(1), TabletSeq(1), TabletSeq(3)).unwrap()];
        if tail_shared {
            spans[0] = EpochSeqSpan::new(Epoch(1), TabletSeq(1), TabletSeq(4)).unwrap();
            spans.push(EpochSeqSpan::new(Epoch(2), TabletSeq(5), TabletSeq(6)).unwrap());
        } else {
            spans.push(EpochSeqSpan::new(tail_epoch, TabletSeq(4), TabletSeq(6)).unwrap());
        }
        let authoritative = LineageHistory::from_spans(TabletSeq::ZERO, spans).unwrap();
        let kept = old
            .rejoin_secondary(
                TID,
                &Rejoin {
                    epoch: Epoch(3),
                    cut: TabletSeq(6),
                    authoritative: authoritative.clone(),
                    max_local_by_slot: BTreeMap::new(),
                    retry_ledger: Vec::new(),
                    source: NodeId(2),
                },
            )
            .unwrap();
        assert!(kept);
        let keep = if tail_shared { 4 } else { 3 };
        let fence = old.tablet_fence_state(TID).unwrap().clone();
        assert_eq!(fence.role, TabletRole::Secondary);
        assert_eq!(
            (fence.installed_epoch, fence.committed_seq),
            (Epoch(3), TabletSeq(6))
        );
        let cov = old.tablet_coverage(TID).unwrap();
        assert_eq!(
            cov.pending_seq_ranges(),
            [SeqRange::new(TabletSeq(keep + 1), TabletSeq(6)).unwrap()],
            "only the range above the shared prefix is copied"
        );
        assert_eq!(pinned.get(tail.series_id).as_ref(), Some(&tail));
        drop(pinned);
        // Inspect the directory too: dropping rows alone could hide a stale definition.
        let expected = keep as usize * 2 + usize::from(tail_shared);
        let wm = ReadWatermark::new(Epoch(3), TabletSeq(6));
        let check = |pool: &Pool| {
            assert_eq!(pool.tablet_fence_state(TID).unwrap().lineage, authoritative);
            let directory = pool.series_directories().pop().unwrap();
            assert_eq!(directory.len(), 2 + usize::from(tail_shared));
            assert_eq!(
                directory.get(tail.series_id).as_ref(),
                tail_shared.then_some(&tail)
            );
            assert!(pool.label_cache_stats().unwrap().eager_bytes > 0);
            assert_eq!(rows(pool, wm).len(), expected);
        };
        check(&old);
        drop(old);
        let reopened =
            Pool::open(fs.crash_image().recover(), "/old", clock.clone(), config).unwrap();
        check(&reopened);
        assert_eq!(
            reopened.tablet_fence_state(TID).unwrap().installed_epoch,
            Epoch(3)
        );
    }
}

#[test]
fn re_promoted_primary_replays_only_the_reused_sequences_across_restart() {
    let clock = Arc::new(SimClock::default());
    let fs = CrashFs::new();
    let mut old = primary(&fs, "/old", &clock);
    let mut replica = open(&fs, "/replica", &clock);
    register(&mut replica, TID.0, TabletRole::Secondary);
    write(&mut old, Epoch(1), 1, 1, 1000, false);
    let mut frames = old.pending_primary_replication(TID, Epoch(1)).unwrap();
    old.advance_committed_seq(TID, Epoch(1), TabletSeq(1))
        .unwrap();
    let enrollment = old.export_enrollment(TID, Epoch(1)).unwrap();
    for round in 2..=4 {
        write(&mut old, Epoch(1), round, 1, round as i64 * 1000, false);
    }
    frames.extend(old.pending_primary_replication(TID, Epoch(1)).unwrap());
    for frame in &mut frames {
        frame.piggybacked_committed_seq = TabletSeq(1);
    }
    let reply = replica.apply_node_replicate_batch(NodeReplicateBatch { frames });
    assert!(reply.results.iter().all(Result::is_ok), "{reply:?}");
    let rejoin = Rejoin {
        epoch: Epoch(3),
        cut: enrollment.cut,
        authoritative: enrollment.lineage,
        max_local_by_slot: enrollment.max_local_by_slot,
        retry_ledger: enrollment.retry_ledger,
        source: NodeId(3),
    };

    // Both kinds of data record can outlive the discarded tail in the shared WAL.
    for (root, mut pool) in [("/old", old), ("/replica", replica)] {
        pool.apply_role_changes(&[RoleChange::Retain(TID, Epoch(2))])
            .unwrap()
            .pop()
            .unwrap()
            .unwrap();
        assert!(pool.rejoin_secondary(TID, &rejoin).unwrap());
        assert_eq!(
            pool.promote_to_primary(TID, Epoch(4)).unwrap(),
            TabletSeq(1)
        );
        // The new tail is shorter, reuses the same series and timestamps, and
        // crosses an incumbent epoch change. Neither the old 2/3 nor 4 is owed.
        write(&mut pool, Epoch(4), 20, 1, 2000, false);
        pool.advance_incumbent_epoch(TID, Epoch(5)).unwrap();
        write(&mut pool, Epoch(5), 30, 1, 3000, false);
        let check = |pool: &Pool| {
            assert!(pool.pending_primary_replication(TID, Epoch(4)).is_err());
            assert!(pool.pending_primary_replication(TID, Epoch(6)).is_err());
            let frames = pool.pending_primary_replication(TID, Epoch(5)).unwrap();
            assert_eq!(frames.len(), 2);
            for (frame, seq, origin, round) in [(&frames[0], 2, 4, 20u8), (&frames[1], 3, 5, 30u8)]
            {
                assert_eq!(frame.epoch, Epoch(5));
                assert_eq!(frame.tablet_seq, TabletSeq(seq));
                assert_eq!(frame.sub_batch_id, SubBatchId(u128::from(round)));
                assert_eq!(frame.payload_sha256, [round; 32]);
                assert_eq!(frame.samples.len(), 1);
                assert_eq!(
                    frame.samples[0].origin,
                    OriginSeq::new(Epoch(origin), TabletSeq(seq), 0)
                );
                assert_eq!(
                    frame.samples[0].value,
                    SampleValue::Float(f64::from(round) * 1000.0)
                );
            }
        };
        check(&pool);
        drop(pool);
        let recovered = fs.crash_image().recover();
        let mut reopened = open(&recovered, root, &clock);
        check(&reopened);
        reopened
            .advance_committed_seq(TID, Epoch(5), TabletSeq(3))
            .unwrap();
        drop(reopened);
        let committed = open(&recovered.crash_image().recover(), root, &clock);
        assert!(committed
            .pending_primary_replication(TID, Epoch(5))
            .unwrap()
            .is_empty());
        let visible = rows(&committed, ReadWatermark::new(Epoch(5), TabletSeq(3)));
        assert_eq!(
            visible.into_values().collect::<Vec<_>>(),
            [1000.0, 20000.0, 30000.0].map(|value| format!("{:?}", SampleValue::Float(value)))
        );
    }
}

#[test]
fn primary_replicates_its_uncommitted_tail_to_the_secondary_of_a_newer_epoch() {
    let clock = Arc::new(SimClock::new(5_000_000));
    let fs = CrashFs::new();
    let mut pool = primary(&fs, "/primary", &clock);
    write(&mut pool, Epoch(1), 1, 3, 1000, true);
    write(&mut pool, Epoch(1), 2, 3, 2000, false);
    pool.advance_incumbent_epoch(TID, Epoch(2)).unwrap();
    let frames = pool.pending_primary_replication(TID, Epoch(2)).unwrap();
    assert_eq!(frames.len(), 1);
    let frame = &frames[0];
    assert_eq!((frame.epoch, frame.tablet_seq), (Epoch(2), TabletSeq(2)));
    assert!(frame
        .samples
        .iter()
        .all(|s| s.origin.epoch == 1 && s.origin.tablet_seq == 2));
    assert_eq!(frame.inline_series_defs.len(), 3);
    // The enrollment cut stays at the committed sequence; the tail follows as frames.
    assert_eq!(
        pool.export_enrollment(TID, Epoch(2)).unwrap().cut,
        TabletSeq(1)
    );
}

fn retagged_tail(clock: &Arc<SimClock>) -> (Pool, Vec<TabletReplicateFrame>) {
    let mut source = primary(&CrashFs::new(), "/primary", clock);
    write(&mut source, Epoch(1), 1, 2, 1000, false);
    source.advance_incumbent_epoch(TID, Epoch(2)).unwrap();
    write(&mut source, Epoch(2), 2, 2, 2000, false);
    let frames = source.pending_primary_replication(TID, Epoch(2)).unwrap();
    assert_eq!(frames.len(), 2);
    (source, frames)
}

fn replacement(fs: &CrashFs, clock: &Arc<SimClock>) -> Pool {
    let mut target = open(fs, "/secondary", clock);
    register(&mut target, TID.0, TabletRole::Secondary);
    target.advance_incumbent_epoch(TID, Epoch(2)).unwrap();
    target
}

#[test]
fn cross_epoch_retries_survive_group_commit_and_restart() {
    let clock = Arc::new(SimClock::default());
    let (mut source, frames) = retagged_tail(&clock);
    let fs = CrashFs::new();
    let mut target = replacement(&fs, &clock);
    let mut pending = frames.clone();
    for frame in &mut pending {
        frame.piggybacked_committed_seq = TabletSeq::ZERO;
    }
    // Retry the first frame after the second has already changed the lineage
    // in this group. Only the retry carries a commit for the first sequence.
    pending.push(frames[0].clone());
    let out = target.apply_node_replicate_batch(NodeReplicateBatch { frames: pending });
    assert!(out.results.iter().all(Result::is_ok), "{out:?}");
    assert_eq!(out.wal_sync_ops, 1);
    let ack = out.results[2].as_ref().unwrap();
    assert_eq!(ack.epoch, Epoch(2));
    assert_eq!(ack.durable_seq, TabletSeq(2));
    assert_eq!(ack.visible_committed_seq, TabletSeq(1));
    assert_eq!(target.maintenance_backlog().0, 4);
    drop(target); // lose the ACK before the primary can advance

    let recovered = fs.crash_image().recover();
    let mut target = open(&recovered, "/secondary", &clock);
    assert_eq!(
        target.tablet_fence_state(TID).unwrap().committed_seq,
        TabletSeq(1)
    );
    let retry = target.apply_node_replicate_batch(NodeReplicateBatch {
        frames: frames.clone(),
    });
    assert!(retry.results.iter().all(Result::is_ok), "{retry:?}");
    assert_eq!(
        retry.results[1].as_ref().unwrap().visible_committed_seq,
        TabletSeq(2)
    );
    drop(target);

    let replayed = recovered.crash_image().recover();
    let mut target = open(&replayed, "/secondary", &clock);
    assert_eq!(
        target.tablet_fence_state(TID).unwrap().committed_seq,
        TabletSeq(2)
    );
    assert_eq!(target.maintenance_backlog().0, 4);
    target.enable_catalog_v2();
    let disk = Mutex::new(target);
    let step = OnlineMaintenance::default()
        .step_at_wall_ms(&disk, 2000)
        .unwrap();
    assert_eq!(step.checkpoint_rows, 4);
    drop(disk);

    let mut target = open(&replayed.crash_image().recover(), "/secondary", &clock);
    source
        .advance_committed_seq(TID, Epoch(2), TabletSeq(2))
        .unwrap();
    let fence = target.tablet_fence_state(TID).unwrap();
    assert_eq!(
        fence.lineage,
        source.tablet_fence_state(TID).unwrap().lineage
    );
    assert_eq!(fence.committed_seq, TabletSeq(2));
    for seq in [TabletSeq(1), TabletSeq(2)] {
        let wm = ReadWatermark::new(Epoch(2), seq);
        let actual = rows(&target, wm);
        assert_eq!(actual, rows(&source, wm));
        assert_eq!(actual.len(), 2 * seq.0 as usize);
    }
    let syncs = target.total_wal_syncs();
    let repeated = target.apply_node_replicate_batch(NodeReplicateBatch {
        frames: frames.clone(),
    });
    assert!(repeated.results.iter().all(Result::is_ok), "{repeated:?}");
    assert_eq!(target.total_wal_syncs(), syncs);
    assert_eq!(target.maintenance_backlog().0, 0);

    clock.advance_ms(DEFAULT_RETRY_LEDGER_TTL_MS);
    let expired = target.apply_node_replicate_batch(NodeReplicateBatch { frames });
    assert!(expired.results.iter().all(Result::is_err));
    assert_eq!(target.total_wal_syncs(), syncs);
}

fn assert_reused_write_is_still_a_retry(pool: &mut Pool, epoch: Epoch) {
    let receipts = pool.export_portable_retry_ledger(TID).unwrap();
    let current = receipts
        .iter()
        .find(|item| item.key.sub_batch_id == SubBatchId(1))
        .unwrap();
    assert_eq!(current.receipt.tablet_seq, TabletSeq(2));
    let watermark = ReadWatermark::new(epoch, TabletSeq(3));
    let before = rows(pool, watermark);
    assert_eq!(before.len(), 1);
    assert_eq!(before.values().next().unwrap(), "Float(2000.0)");
    let syncs = pool.total_wal_syncs();
    write(pool, epoch, 1, 1, 1000, false);
    assert_eq!(pool.total_wal_syncs(), syncs);
    assert_eq!(
        pool.tablet_fence_state(TID).unwrap().durable_seq,
        TabletSeq(3)
    );
    assert_eq!(rows(pool, watermark), before);
}

#[test]
fn primary_wal_replay_prefers_the_new_client_generation_after_a_clock_reset() {
    let fs = CrashFs::new();
    let clock = Arc::new(SimClock::default());
    let mut pool = primary(&fs, "/primary", &clock);
    write(&mut pool, Epoch(1), 1, 1, 1000, true);
    clock.advance_ms(DEFAULT_RETRY_LEDGER_TTL_MS - 10_000);
    let pool = Mutex::new(pool);
    assert!(
        OnlineMaintenance::default()
            .step(&pool)
            .unwrap()
            .manifest_published
    );
    let mut pool = pool.into_inner();
    clock.advance_ms(11_000);
    write(&mut pool, Epoch(1), 1, 1, 1000, true);
    write(&mut pool, Epoch(1), 2, 1, 1000, true);
    assert_eq!(
        pool.tablet_fence_state(TID).unwrap().committed_seq,
        TabletSeq(3)
    );
    drop(pool);

    let reset = Arc::new(SimClock::default());
    let mut recovered = open(&fs.crash_image().recover(), "/primary", &reset);
    assert_eq!(recovered.replica_replay_count(), 0);
    let receipts = recovered.export_portable_retry_ledger(TID).unwrap();
    assert_eq!(
        receipts
            .iter()
            .find(|item| item.key.sub_batch_id == SubBatchId(1))
            .unwrap()
            .receipt
            .tablet_seq,
        TabletSeq(2)
    );
    reset.advance_ms(11_000);
    assert_reused_write_is_still_a_retry(&mut recovered, Epoch(1));
}

#[test]
fn rejoining_secondary_and_history_copy_keep_the_newest_client_generation() {
    for include_at_enrollment in [true, false] {
        let clock = Arc::new(SimClock::default());
        let fs = CrashFs::new();
        let mut source = primary(&CrashFs::new(), "/source", &clock);
        let mut returning = open(&fs, "/return", &clock);
        register(&mut returning, 1, TabletRole::Secondary);
        write(&mut source, Epoch(1), 1, 1, 1000, false);
        let frames = source.pending_primary_replication(TID, Epoch(1)).unwrap();
        clock.advance_ms(100_000);
        let replay = returning.apply_node_replicate_batch(NodeReplicateBatch { frames });
        assert!(replay.results[0].is_ok());
        source
            .advance_committed_seq(TID, Epoch(1), TabletSeq(1))
            .unwrap();
        source.advance_incumbent_epoch(TID, Epoch(2)).unwrap();
        clock.advance_ms(DEFAULT_RETRY_LEDGER_TTL_MS - 99_000);
        write(&mut source, Epoch(2), 1, 1, 1000, true);
        write(&mut source, Epoch(2), 2, 1, 1000, true);
        clock.advance_ms(9_000);
        let enrollment = source.export_enrollment(TID, Epoch(2)).unwrap();
        let rejoin = Rejoin {
            epoch: Epoch(2),
            cut: enrollment.cut,
            authoritative: enrollment.lineage,
            max_local_by_slot: enrollment.max_local_by_slot,
            retry_ledger: if include_at_enrollment {
                enrollment.retry_ledger
            } else {
                Vec::new()
            },
            source: NodeId(1),
        };
        assert!(returning.rejoin_secondary(TID, &rejoin).unwrap());
        let inspect = |target: &Pool| {
            target
                .export_portable_retry_ledger(TID)
                .unwrap()
                .into_iter()
                .find(|item| item.key.sub_batch_id == SubBatchId(1))
                .unwrap()
        };
        assert_eq!(
            inspect(&returning).receipt.tablet_seq,
            TabletSeq(if include_at_enrollment { 2 } else { 1 })
        );
        assert!(copy_one_slice(&source, &mut returning, Epoch(2), 16));
        assert!(returning
            .tablet_coverage(TID)
            .unwrap()
            .pending_seq_ranges()
            .is_empty());
        let receipt = inspect(&returning);
        assert_eq!(receipt.receipt.tablet_seq, TabletSeq(2));
        assert_eq!(receipt.receipt.epoch, Epoch(2));
        assert_eq!(receipt.age_ms, 9_000);
        assert_eq!(returning.replica_replay_count(), 1);
        drop(returning);
        let mut returning = open(&fs.crash_image().recover(), "/return", &clock);
        clock.advance_ms(91_000);
        assert_eq!(
            returning.promote_to_primary(TID, Epoch(3)).unwrap(),
            TabletSeq(3)
        );
        assert_reused_write_is_still_a_retry(&mut returning, Epoch(3));
    }
}

#[test]
fn delayed_first_delivery_does_not_strand_a_fresh_primary_sequence_after_ttl() {
    use hourwing_tablet_store::PreparedReplicateBatch;

    let verified = |target: &mut Pool, frame: TabletReplicateFrame| {
        let batch = NodeReplicateBatch {
            frames: vec![frame],
        };
        let result = match target.prepare_verified_primary_batch(batch) {
            PreparedReplicateBatch::Immediate(ready) => ready,
            PreparedReplicateBatch::Pending {
                flush,
                tentative_results,
                wal_sync_ops,
            } => {
                let durable = flush.flush_durable();
                target.finish_prepared_replicate_batch(tentative_results, wal_sync_ops, durable)
            }
        };
        result.results.into_iter().next().unwrap()
    };
    let clock = Arc::new(SimClock::default());
    let mut source = primary(&CrashFs::new(), "/primary", &clock);
    source.advance_incumbent_epoch(TID, Epoch(2)).unwrap();
    let fs = CrashFs::new();
    let mut replica = replacement(&fs, &clock);
    write(&mut source, Epoch(2), 1, 2, 1000, false);
    // No bytes reached the replica until the primary's client entry had expired.
    clock.advance_ms(DEFAULT_RETRY_LEDGER_TTL_MS + 1);
    let pending = |node: &Pool| {
        node.pending_primary_replication(TID, Epoch(2))
            .unwrap()
            .pop()
            .unwrap()
    };
    let recovered = pending(&source);
    assert_eq!(
        verified(&mut replica, recovered.clone())
            .unwrap()
            .durable_seq,
        TabletSeq(1)
    );
    source
        .advance_committed_seq(TID, Epoch(2), TabletSeq(1))
        .unwrap();
    write(&mut source, Epoch(2), 1, 2, 1000, false);
    let fresh = pending(&source);
    assert_eq!(fresh.tablet_seq, TabletSeq(2));
    let syncs = replica.total_wal_syncs();
    let mut invalid = fresh.clone();
    invalid.payload_sha256[0] ^= 0xff;
    assert!(verified(&mut replica, invalid).is_err());
    let mut invalid = fresh.clone();
    invalid.piggybacked_committed_seq = TabletSeq(1);
    assert!(verified(&mut replica, invalid).is_err());
    let mut invalid = fresh.clone();
    invalid.tablet_seq = TabletSeq(3);
    assert!(verified(&mut replica, invalid).is_err());
    assert!(replica
        .apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![fresh.clone()]
        })
        .results[0]
        .is_err());
    assert_eq!(replica.total_wal_syncs(), syncs);
    let accepted = verified(&mut replica, fresh.clone()).unwrap();
    assert_eq!(accepted.visible_committed_seq, TabletSeq(2));
    assert_eq!(replica.total_wal_syncs(), syncs + 1);
    drop(replica);
    let mut replica = open(&fs.crash_image().recover(), "/secondary", &clock);
    let exported = replica.export_portable_retry_ledger(TID).unwrap();
    assert_eq!(exported.len(), 1);
    assert_eq!(exported[0].receipt.tablet_seq, TabletSeq(2));
    let syncs = replica.total_wal_syncs();
    assert!(verified(&mut replica, recovered).is_ok());
    assert!(verified(&mut replica, fresh).is_ok());
    assert_eq!(replica.total_wal_syncs(), syncs);
    source
        .advance_committed_seq(TID, Epoch(2), TabletSeq(2))
        .unwrap();
    write(&mut source, Epoch(2), 2, 2, 2000, false);
    let accepted = verified(&mut replica, pending(&source)).unwrap();
    assert_eq!(accepted.visible_committed_seq, TabletSeq(3));
    source
        .advance_committed_seq(TID, Epoch(2), TabletSeq(3))
        .unwrap();
    let watermark = ReadWatermark::new(Epoch(2), TabletSeq(3));
    assert_eq!(rows(&source, watermark), rows(&replica, watermark));
}

#[test]
fn lost_group_reply_can_be_recovered_after_ttl_without_reviving_client_ids() {
    use hourwing_tablet_store::PreparedReplicateBatch;
    for checkpoint in [None, Some(false), Some(true)] {
        let clock = Arc::new(SimClock::default());
        let (mut source, frames) = retagged_tail(&clock);
        let fs = CrashFs::new();
        let mut target = replacement(&fs, &clock);
        let accepted = target.apply_node_replicate_batch(NodeReplicateBatch {
            frames: frames.clone(),
        });
        assert!(accepted.results.iter().all(Result::is_ok));
        assert_eq!(accepted.wal_sync_ops, 1);
        // The secondary was durable, but the primary never got its reply.
        assert_eq!(
            source.tablet_fence_state(TID).unwrap().committed_seq,
            TabletSeq::ZERO
        );
        clock.advance_ms(DEFAULT_RETRY_LEDGER_TTL_MS + 1);
        if let Some(v2) = checkpoint {
            if v2 {
                target.enable_catalog_v2();
            }
            let shared = Mutex::new(target);
            let step = OnlineMaintenance::default()
                .step_at_wall_ms(&shared, 2000)
                .unwrap();
            assert_eq!(step.checkpoint_rows, 4);
            drop(shared);
        } else {
            drop(target);
        }
        let mut target = open(&fs.crash_image().recover(), "/secondary", &clock);
        assert!(target.export_portable_retry_ledger(TID).unwrap().is_empty());
        let syncs = target.total_wal_syncs();
        let pending = source.pending_primary_replication(TID, Epoch(2)).unwrap();
        assert_eq!(pending.len(), 2);
        let verify = |target: &mut Pool, frames| {
            let PreparedReplicateBatch::Immediate(reply) =
                target.prepare_verified_primary_batch(NodeReplicateBatch { frames })
            else {
                panic!("an already committed response must require no new WAL write")
            };
            assert_eq!(reply.wal_sync_ops, 0);
            reply.results
        };
        let mut invalid = vec![pending[0].clone(); 6];
        invalid[0].sub_batch_id = SubBatchId(91);
        invalid[1].payload_sha256[0] ^= 0xff;
        invalid[2].epoch = Epoch(1);
        invalid[3].samples[0].origin.epoch = 2;
        invalid[4].inline_series_defs[0].canonical_labels[0]
            .value
            .push('x');
        invalid[5].piggybacked_committed_seq = TabletSeq::ZERO;
        assert!(verify(&mut target, invalid).iter().all(Result::is_err));
        let receipts = verify(&mut target, pending);
        assert!(receipts.iter().all(Result::is_ok), "{receipts:?}");
        assert_eq!(receipts[1].as_ref().unwrap().durable_seq, TabletSeq(2));
        assert!(target.export_portable_retry_ledger(TID).unwrap().is_empty());
        let expired = target.apply_node_replicate_batch(NodeReplicateBatch { frames });
        assert!(expired.results.iter().all(Result::is_err));
        assert_eq!(target.total_wal_syncs(), syncs);
        source
            .advance_committed_seq(TID, Epoch(2), TabletSeq(2))
            .unwrap();
        let watermark = ReadWatermark::new(Epoch(2), TabletSeq(2));
        assert_eq!(rows(&target, watermark), rows(&source, watermark));
        assert_eq!(rows(&target, watermark).len(), 4);
    }
}

#[test]
fn forged_retries_cannot_commit_a_retagged_frame_in_the_same_batch() {
    let clock = Arc::new(SimClock::default());
    let (_, tail) = retagged_tail(&clock);
    let fs = CrashFs::new();
    let mut target = replacement(&fs, &clock);
    let old = &tail[0];
    let mut frames = vec![old.clone(); 12];
    frames[0].piggybacked_committed_seq = TabletSeq::ZERO;
    frames[1].payload_sha256[0] ^= 1;
    frames[2].sub_batch_id = SubBatchId(42);
    frames[3].epoch = Epoch(1);
    frames[4].epoch = Epoch(3);
    frames[5].tablet_seq = TabletSeq(2);
    frames[6].samples[1].origin.epoch = 2;
    frames[7].samples[1].origin.tablet_seq = 2;
    frames[8].samples.clear();
    frames[9].scope_id = ScopeId(3);
    frames[10].inline_series_defs[0].canonical_labels.clear();
    for sample in &mut frames[11].samples {
        sample.origin.epoch = 2;
    }
    let out = target.apply_node_replicate_batch(NodeReplicateBatch { frames });
    assert!(out.results[0].is_ok());
    assert!(matches!(
        out.results[1],
        Err(ContractError::PayloadDigestMismatch(_))
    ));
    assert!(matches!(
        out.results[3],
        Err(ContractError::StaleEpoch { .. })
    ));
    assert!(out.results[1..].iter().all(Result::is_err), "{out:?}");
    drop(target);
    let mut target = open(&fs.crash_image().recover(), "/secondary", &clock);
    let fence = target.tablet_fence_state(TID).unwrap();
    assert_eq!(fence.durable_seq, TabletSeq(1));
    assert_eq!(fence.committed_seq, TabletSeq::ZERO);
    assert_eq!(fence.lineage.epoch_of(TabletSeq(1)), Some(Epoch(1)));
    let ok = target.apply_node_replicate_batch(NodeReplicateBatch {
        frames: vec![old.clone()],
    });
    assert_eq!(
        ok.results[0].as_ref().unwrap().visible_committed_seq,
        TabletSeq(1)
    );
}

#[test]
fn a_matching_portable_receipt_cannot_replace_local_lineage() {
    let clock = Arc::new(SimClock::default());
    let (mut source, frames) = retagged_tail(&clock);
    let mut target = replacement(&CrashFs::new(), &clock);
    let mut first = frames[0].clone();
    first.piggybacked_committed_seq = TabletSeq::ZERO;
    let out = target.apply_node_replicate_batch(NodeReplicateBatch {
        frames: vec![first],
    });
    assert!(out.results[0].is_ok());
    source
        .advance_committed_seq(TID, Epoch(2), TabletSeq(1))
        .unwrap();
    let mut entries = source.export_portable_retry_ledger(TID).unwrap();
    assert_eq!(entries.len(), 1);
    let mut forged = frames[0].clone();
    forged.sub_batch_id = SubBatchId(99);
    entries[0].key.sub_batch_id = forged.sub_batch_id;
    entries[0].receipt.epoch = Epoch(2);
    for sample in &mut forged.samples {
        sample.origin.epoch = 2;
    }
    target.install_portable_retry_ledger(TID, &entries).unwrap();
    let out = target.apply_node_replicate_batch(NodeReplicateBatch {
        frames: vec![forged],
    });
    assert!(out.results[0].is_err());
    assert_eq!(
        target.tablet_fence_state(TID).unwrap().committed_seq,
        TabletSeq::ZERO
    );
}

#[test]
fn empty_writes_cannot_reserve_a_sequence_or_supply_a_replication_origin() {
    let clock = Arc::new(SimClock::default());
    let mut source = primary(&CrashFs::new(), "/primary", &clock);
    let labels = vec![CanonicalLabel::new("__name__", "empty_frame").unwrap()];
    let (def, _) = source
        .allocate_series(TID, SCOPE, SlotId(1), labels, OriginSeq::ZERO)
        .unwrap();
    let empty = TabletWriteSubBatch {
        tablet_id: TID,
        epoch: Epoch(1),
        scope_id: SCOPE,
        sub_batch_id: SubBatchId(1),
        payload_sha256: [1; 32],
        series_defs: vec![def.clone()],
        samples: Vec::new(),
        exemplars: Vec::new(),
    };
    let mut valid = empty.clone();
    valid
        .samples
        .push((def.series_id, 1000, SampleValue::Float(1.0)));
    let out = source.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![empty.clone(), valid, empty],
    });
    assert!(matches!(
        out.results[0],
        Err(ContractError::InvalidArgument(_))
    ));
    let accepted = out.results[1].as_ref().unwrap();
    assert!(!accepted.deduplicated_from_ledger);
    assert_eq!(accepted.receipt.tablet_seq, TabletSeq(1));
    // A primary receipt lookup with the original ID and digest needs no rows.
    let lookup = out.results[2].as_ref().unwrap();
    assert!(lookup.deduplicated_from_ledger);
    assert_eq!(lookup.receipt, accepted.receipt);

    source.advance_incumbent_epoch(TID, Epoch(2)).unwrap();
    let frames = source.pending_primary_replication(TID, Epoch(2)).unwrap();
    let mut missing = frames[0].clone();
    missing.samples.clear();
    // An inline definition can predate the write. Its first_origin cannot
    // prove the missing frame's epoch, even when the sequence happens to match.
    assert_eq!(missing.inline_series_defs.len(), 1);
    let fs = CrashFs::new();
    let mut target = replacement(&fs, &clock);
    let rejected = target.apply_node_replicate_batch(NodeReplicateBatch {
        frames: vec![missing],
    });
    assert!(matches!(
        rejected.results[0],
        Err(ContractError::InvalidArgument(_))
    ));
    assert_eq!(rejected.wal_sync_ops, 0);
    drop(target);
    let mut target = open(&fs.crash_image().recover(), "/secondary", &clock);
    let fence = target.tablet_fence_state(TID).unwrap();
    assert_eq!(fence.durable_seq, TabletSeq::ZERO);
    assert!(fence.lineage.spans().is_empty());
    assert!(fence.max_local_by_slot.is_empty());
    let out = target.apply_node_replicate_batch(NodeReplicateBatch { frames });
    assert!(out.results[0].is_ok());
    assert_eq!(
        target
            .tablet_fence_state(TID)
            .unwrap()
            .lineage
            .epoch_of(TabletSeq(1)),
        Some(Epoch(1))
    );
}

/// Registers `tablet` with `role` at epoch 1, covering slots `128 * (tablet - 1)..`.
fn register(pool: &mut Pool, tablet: u64, role: TabletRole) {
    let tid = TabletId(tablet);
    let start = (128 * (tablet - 1)) as u16;
    let slots = SlotRange::new(start, start + 127).unwrap();
    pool.register_tablet(TabletRegistration::standard(
        GROUP,
        tid,
        slots,
        Epoch(1),
        role,
        CoverageManifest::new_full(GROUP, tid, slots, Epoch(1)),
    ))
    .unwrap();
}

#[test]
fn one_catalog_change_installs_with_one_wal_append_and_one_manifest_publication() {
    let clock = Arc::new(SimClock::new(5_000_000));
    let fs = CrashFs::new();
    let mut pool = open(&fs, "/node", &clock);
    pool.enable_catalog_v2();
    register(&mut pool, 1, TabletRole::Secondary);
    register(&mut pool, 2, TabletRole::Primary);
    register(&mut pool, 3, TabletRole::Primary);
    register(&mut pool, 4, TabletRole::Secondary);

    // Tablet 1 is promoted, tablet 2 keeps its primary, tablet 3 leaves the active pair, and an
    // unknown tablet fails alone.
    let syncs = pool.total_wal_syncs();
    let results = pool
        .apply_role_changes(&[
            RoleChange::Promote(TabletId(1), Epoch(2)),
            RoleChange::AdvanceIncumbent(TabletId(2), Epoch(2)),
            RoleChange::Retain(TabletId(3), Epoch(2)),
            RoleChange::Promote(TabletId(9), Epoch(2)),
        ])
        .unwrap();
    assert_eq!(pool.total_wal_syncs(), syncs + 1);
    assert!(results[..3].iter().all(Result::is_ok), "{results:?}");
    assert!(results[3].is_err());

    // Tablet 4 enrolls again at epoch 2 without keeping its copy, tablet 3 is reclaimed and a
    // new tablet 5 enrolls fresh.
    let fresh = |tablet: u64| {
        let tid = TabletId(tablet);
        let start = (128 * (tablet - 1)) as u16;
        let slots = SlotRange::new(start, start + 127).unwrap();
        let coverage = CoverageManifest::new_enrolling_with_backfill(
            GROUP,
            tid,
            slots,
            Epoch(2),
            TabletSeq::ZERO,
            Some(CoverageManifest::ALL_TIME),
            NodeId(2),
        )
        .unwrap();
        Box::new(TabletRegistration::backfilling_secondary(
            GROUP,
            tid,
            slots,
            Epoch(2),
            TabletSeq::ZERO,
            BTreeMap::new(),
            coverage,
        ))
    };
    let manifest = pool.manifest_seq();
    let results = pool
        .apply_catalog_changes(vec![
            CatalogChange::Enroll {
                rejoin: None,
                fresh: fresh(4),
            },
            CatalogChange::Remove(TabletId(3)),
            CatalogChange::Enroll {
                rejoin: None,
                fresh: fresh(5),
            },
            CatalogChange::Remove(TabletId(9)),
        ])
        .unwrap();
    assert_eq!(
        results
            .iter()
            .map(|r| *r.as_ref().unwrap())
            .collect::<Vec<_>>(),
        [false, true, false, false]
    );
    assert_eq!(pool.manifest_seq(), manifest + 1);

    let check = |pool: &Pool| {
        let role = |tablet| {
            pool.tablet_fence_state(TabletId(tablet))
                .map(|f| (f.role, f.installed_epoch))
        };
        assert_eq!(role(1).unwrap(), (TabletRole::Primary, Epoch(2)));
        assert_eq!(role(2).unwrap(), (TabletRole::Primary, Epoch(2)));
        assert_eq!(role(3).ok(), None);
        assert_eq!(role(4).unwrap(), (TabletRole::Secondary, Epoch(2)));
        assert_eq!(role(5).unwrap(), (TabletRole::Secondary, Epoch(2)));
    };
    check(&pool);
    drop(pool);
    check(&open(&fs.crash_image().recover(), "/node", &clock));
}
