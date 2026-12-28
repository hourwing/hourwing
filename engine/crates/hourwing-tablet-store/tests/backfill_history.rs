// SPDX-License-Identifier: Apache-2.0
//! Committed overwrites must survive physical rewrites until the reader or
//! backfill selector has chosen its own visible prefix.

use hourwing_faultfs::CrashFs;
use hourwing_tablet_contract::{
    CanonicalLabel, CommittedReadView, CompactionPolicy, ContractError, CoverageManifest, Epoch,
    LogicalSliceSelector, NodeId, NodeReplicateBatch, NodeWriteBatch, OriginSeq, ReadWatermark,
    SampleValue, ScopeGroupId, ScopeId, ScopeTier, SeqRange, SeriesId, SimClock, SimStepEngine,
    SlotId, SlotRange, SubBatchId, TabletId, TabletRegistration, TabletRole, TabletSeq,
    TabletStorageEngine, TabletWriteSubBatch, TimeRange, TimedSample,
};
use hourwing_tablet_store::{
    decode_logical_slice, encode_logical_slice, CompactionExecution, OnlineMaintenance,
    PersistentTabletPool, Rejoin, TabletPoolConfig,
};
use parking_lot::Mutex;
use std::sync::Arc;

#[path = "backfill_history/rejoin_overlap.rs"]
mod rejoin_overlap;

type Pool = PersistentTabletPool<CrashFs, SimClock>;
const T: TabletId = TabletId(1);
const G: ScopeGroupId = ScopeGroupId::SHARED;
const S: ScopeId = ScopeId(2);
const TS: i64 = 1_000;

fn slots() -> SlotRange {
    SlotRange::new(0, 127).unwrap()
}

fn open(fs: &CrashFs) -> Pool {
    Pool::open(
        fs.clone(),
        "/history",
        Arc::new(SimClock::new(1_000_000)),
        TabletPoolConfig::default(),
    )
    .unwrap()
}

fn member(fs: &CrashFs, role: TabletRole) -> Pool {
    let mut pool = open(fs);
    pool.enable_catalog_v2();
    pool.register_tablet(TabletRegistration::standard(
        G,
        T,
        slots(),
        Epoch(1),
        role,
        CoverageManifest::new_full(G, T, slots(), Epoch(1)),
    ))
    .unwrap();
    pool
}

// Two keys at one timestamp force a cursor when the page budget is one row.
// Only the last occurrence of "history" in each write should survive compaction.
fn append(pool: &mut Pool, epoch: Epoch, seq: u64) -> SeriesId {
    let mut defs = Vec::new();
    let mut allocate = |slot, name| {
        let (def, fresh) = pool
            .allocate_series(
                T,
                S,
                SlotId(slot),
                vec![CanonicalLabel::new("__name__", name).unwrap()],
                OriginSeq::ZERO,
            )
            .unwrap();
        let id = def.series_id;
        if fresh {
            defs.push(def);
        }
        id
    };
    let id = allocate(1, "history");
    let other = allocate(2, "other");
    let value = seq as f64 * 10.0;
    let result = pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: T,
            epoch,
            scope_id: S,
            sub_batch_id: SubBatchId(seq.into()),
            payload_sha256: [seq as u8; 32],
            series_defs: defs,
            samples: vec![
                (id, TS, SampleValue::Float(-value)),
                (other, TS, SampleValue::Float(value + 1.0)),
                (id, TS, SampleValue::Float(value)),
            ],
            exemplars: Vec::new(),
        }],
    });
    assert_eq!(
        result.results[0].as_ref().unwrap().receipt.tablet_seq,
        TabletSeq(seq)
    );
    id
}

fn replicate(source: &Pool, target: &mut Pool, epoch: Epoch) {
    let mut frames = source.pending_primary_replication(T, epoch).unwrap();
    assert!(!frames.is_empty());
    for frame in &mut frames {
        frame.piggybacked_committed_seq = frame.tablet_seq;
    }
    let count = frames.len();
    let ack = target.apply_node_replicate_batch(NodeReplicateBatch { frames });
    assert_eq!(ack.results.len(), count);
    assert!(ack.results.iter().all(Result::is_ok), "{ack:?}");
}

fn selector(start: u64, end: u64) -> LogicalSliceSelector {
    LogicalSliceSelector {
        scope_group: G,
        tablet_id: T,
        slot_range: slots(),
        scope_filter: None,
        seq_range: SeqRange::new(TabletSeq(start), TabletSeq(end)).unwrap(),
        time_range: CoverageManifest::ALL_TIME,
    }
}

fn check_point(rows: &[TimedSample], id: SeriesId, epoch: Epoch, seq: u64) {
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(row.series_id, id);
    assert_eq!(row.timestamp_ms, TS);
    assert_eq!(row.origin, OriginSeq::new(epoch, TabletSeq(seq), 1));
    assert_eq!(row.value, SampleValue::Float(seq as f64 * 10.0));
}

fn check_cut(pool: &Pool, id: SeriesId, epoch: Epoch, seq: u64) {
    let wm = ReadWatermark::new(epoch, TabletSeq(seq));
    let window = TimeRange::inclusive(TS - 1, TS).unwrap();
    let view = pool.open_read_view(T, S, wm).unwrap();
    check_point(
        &view.query_series_samples(id, window).unwrap(),
        id,
        epoch,
        seq,
    );
    for start in 1..=seq {
        let (header, chunks) = pool.export_logical_slice(&selector(start, seq)).unwrap();
        assert_eq!(header.selector.seq_range.end_inclusive, TabletSeq(seq));
        assert!(header
            .retry_ledger_entries
            .iter()
            .all(|e| e.receipt.tablet_seq <= TabletSeq(seq)));
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0].samples.len() as u64, 2 * (seq - start + 1));
        let rows: Vec<_> = chunks[0]
            .samples
            .iter()
            .filter(|s| s.series_id == id && s.origin.tablet_seq == seq)
            .cloned()
            .collect();
        check_point(&rows, id, epoch, seq);
    }
}

fn physical_rows(pool: &Pool) -> u64 {
    pool.l1_parts(T)
        .unwrap()
        .iter()
        .map(|p| p.sample_count)
        .sum()
}

#[test]
fn online_split_preserves_old_cut_and_current_reads_across_publication() {
    let fs = CrashFs::new();
    let mut pool = member(&fs, TabletRole::Primary);
    let id = append(&mut pool, Epoch(1), 1);
    append(&mut pool, Epoch(1), 2);
    pool.advance_committed_seq(T, Epoch(1), TabletSeq(2))
        .unwrap();
    let check = |p: &Pool| {
        check_cut(p, id, Epoch(1), 1);
        check_cut(p, id, Epoch(1), 2);
    };
    check(&pool);
    let shared = Mutex::new(pool);
    let mut worker = OnlineMaintenance::default();
    let checkpoint = worker.step_at_wall_ms(&shared, TS).unwrap();
    assert_eq!(checkpoint.checkpoint_rows, 6);
    check(&shared.lock());
    let wm = ReadWatermark::new(Epoch(1), TabletSeq(1));
    let pinned = shared.lock().open_read_view(T, S, wm).unwrap();
    let export = shared.lock().prepare_slice_export(&selector(1, 1)).unwrap();
    fs.start_recording(128).unwrap();
    assert_eq!(worker.step_at_wall_ms(&shared, TS).unwrap().l0_splits, 1);
    let steps = fs.steps();
    assert!(steps.len() > 1);
    for step in steps {
        check(&open(&step.durable_image().recover()));
    }
    let window = TimeRange::inclusive(TS - 1, TS).unwrap();
    check_point(
        &pinned.query_series_samples(id, window).unwrap(),
        id,
        Epoch(1),
        1,
    );
    let (_, chunks) = export.run(2).unwrap().unwrap();
    assert_eq!(chunks[0].samples.len(), 2);
    assert!(chunks[0].samples.iter().all(|s| s.origin.tablet_seq == 1));
    let pool = open(&fs.crash_image().recover());
    assert_eq!(physical_rows(&pool), 4);
    check(&pool);
    for seq in [1, 2] {
        let wm = ReadWatermark::new(Epoch(1), TabletSeq(seq));
        let mut visited = 0;
        pool.open_selected_read_view(T, S, wm, &[window])
            .unwrap()
            .visit_series_selected(
                &[window],
                Some(&[id]),
                |_, windows| {
                    windows.push(window);
                    true
                },
                std::convert::identity,
                |_, rows| {
                    check_point(&rows, id, Epoch(1), seq);
                    visited += 1;
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(visited, 1);
        let mut scan = pool
            .pin_rate_read(T, S, wm, window)
            .unwrap()
            .prepare("history".into(), false, &|| false)
            .unwrap();
        let mut points = Vec::new();
        assert_eq!(scan.next_series(&mut points, &|| false).unwrap(), Some(id));
        assert_eq!(points, [(TS, seq as f64 * 10.0)]);
        assert_eq!(scan.next_series(&mut points, &|| false).unwrap(), None);
    }
}

#[test]
fn online_cut_keeps_a_small_uncovered_suffix_until_it_is_reclaimable() {
    let fs = CrashFs::new();
    let mut pool = member(&fs, TabletRole::Primary);
    let epoch = Epoch(1);
    let id = append(&mut pool, epoch, 1);
    pool.advance_committed_seq(T, epoch, TabletSeq(1)).unwrap();
    append(&mut pool, epoch, 2);
    let segment = pool.active_wal_segment_seq();
    let shared = Mutex::new(pool);
    let mut worker = OnlineMaintenance::default();
    fs.start_recording(128).unwrap();
    let first = worker.step_at_wall_ms(&shared, TS).unwrap();
    assert_eq!(first.checkpoint_rows, 3);
    assert_eq!(first.wal_segments_unlinked, 0);
    assert_eq!(shared.lock().active_wal_segment_seq(), segment);
    let steps = fs.steps();
    assert!(!steps.is_empty());
    for step in steps {
        let recovered = open(&step.durable_image().recover());
        let fence = recovered.tablet_fence_state(T).unwrap();
        assert_eq!(fence.durable_seq, TabletSeq(2));
        assert_eq!(fence.committed_seq, TabletSeq(1));
        check_cut(&recovered, id, epoch, 1);
        assert!(matches!(
            recovered.prepare_slice_export(&selector(1, 2)),
            Err(ContractError::ReadWatermarkNotReached { .. })
        ));
    }
    let disk = fs.crash_image().recover();
    let shared = Mutex::new(open(&disk));
    shared
        .lock()
        .advance_committed_seq(T, epoch, TabletSeq(2))
        .unwrap();
    let second = OnlineMaintenance::default()
        .step_at_wall_ms(&shared, TS)
        .unwrap();
    assert_eq!(second.checkpoint_rows, 3);
    assert_eq!(second.wal_segments_unlinked, 1);
    assert_eq!(shared.lock().active_wal_segment_seq(), segment + 1);
    let reopened = open(&disk.crash_image().recover());
    check_cut(&reopened, id, epoch, 1);
    check_cut(&reopened, id, epoch, 2);
}

#[test]
fn a_straddling_checkpoint_keeps_earlier_cuts_and_hides_the_uncommitted_tail() {
    let fs = CrashFs::new();
    let mut pool = member(&fs, TabletRole::Primary);
    let epoch = Epoch(1);
    let id = append(&mut pool, epoch, 1);
    append(&mut pool, epoch, 2);
    pool.advance_committed_seq(T, epoch, TabletSeq(2)).unwrap();
    append(&mut pool, epoch, 3);
    // The synchronous checkpoint can include the durable, uncommitted tail.
    let part = pool.sim_step_checkpoint_l0().unwrap().pop().unwrap();
    pool.sim_step_compact_l0_to_l1(part.part_id).unwrap();
    assert_eq!(physical_rows(&pool), 6);
    check_cut(&pool, id, epoch, 1);
    check_cut(&pool, id, epoch, 2);
    assert!(matches!(
        pool.prepare_slice_export(&selector(1, 3)),
        Err(ContractError::ReadWatermarkNotReached { .. })
    ));
    let latest = pool
        .open_read_view(T, S, ReadWatermark::new(epoch, TabletSeq(3)))
        .unwrap();
    check_point(
        &latest
            .query_series_samples(id, CoverageManifest::ALL_TIME)
            .unwrap(),
        id,
        epoch,
        2,
    );
    pool.advance_committed_seq(T, epoch, TabletSeq(3)).unwrap();
    check_cut(&pool, id, epoch, 3);
}

#[test]
fn merge_and_hash_split_keep_cross_epoch_versions_and_donor_clamp() {
    let fs = CrashFs::new();
    let mut pool = member(&fs, TabletRole::Primary);
    let write_part = |pool: &mut Pool, epoch: Epoch, seq: u64| {
        let id = append(pool, epoch, seq);
        pool.advance_committed_seq(T, epoch, TabletSeq(seq))
            .unwrap();
        let part = pool.sim_step_checkpoint_l0().unwrap().pop().unwrap();
        pool.sim_step_compact_l0_to_l1(part.part_id).unwrap();
        id
    };
    let id = write_part(&mut pool, Epoch(1), 1);
    pool.advance_incumbent_epoch(T, Epoch(2)).unwrap();
    assert_eq!(write_part(&mut pool, Epoch(2), 2), id);
    let policy = CompactionPolicy {
        tier: ScopeTier::Small,
        s_max: 10,
        a_max_bps: 20_000,
        samples_max: 100,
        t_max_ms: 10_000,
    };
    let ids: Vec<_> = pool
        .l1_parts(T)
        .unwrap()
        .iter()
        .map(|p| p.part_id)
        .collect();
    assert_eq!(ids.len(), 2);
    let merged = pool.compact_l1_parts(T, &ids, 2, policy).unwrap();
    let CompactionExecution::Merged {
        output: (_, meta), ..
    } = merged
    else {
        panic!("expected one merged part");
    };
    assert_eq!(meta.sample_count, 4);
    assert_eq!(meta.series_bitmap.len(), 2);
    check_cut(&pool, id, Epoch(1), 1);
    check_cut(&pool, id, Epoch(2), 2);
    let split = pool
        .compact_l1_parts(
            T,
            &[meta.part_id],
            2,
            CompactionPolicy { s_max: 1, ..policy },
        )
        .unwrap();
    assert!(matches!(
        split,
        CompactionExecution::HashSplit {
            union_series: 2,
            ..
        }
    ));
    let disk = fs.crash_image().recover();
    let mut pool = open(&disk);
    assert_eq!(physical_rows(&pool), 4);
    check_cut(&pool, id, Epoch(1), 1);
    check_cut(&pool, id, Epoch(2), 2);
    pool.fence_tablet(T, Epoch(3)).unwrap();
    let clamp = ReadWatermark::new(Epoch(1), TabletSeq(1));
    pool.mark_retained_source(T, Some(clamp)).unwrap();
    let donor = open(&disk.crash_image().recover());
    let (header, chunks) = donor.export_logical_slice(&selector(1, 1)).unwrap();
    assert_eq!(header.source_epoch, Epoch(1));
    assert_eq!(chunks[0].samples.len(), 2);
    assert!(chunks[0]
        .samples
        .iter()
        .all(|s| s.origin.is_visible_at(clamp)));
    assert!(matches!(
        donor.prepare_slice_export(&selector(1, 2)),
        Err(ContractError::ReadWatermarkNotReached { .. })
    ));
}

// Follow the product BACKFILL request, page encoding, staged install and
// durable cursor. Reopen between pages so coverage cannot rely on RAM.
fn fill_one_sequence(source: &Pool, mut target: Pool, mut disk: CrashFs, seq: u64) -> Pool {
    for page in 0..2 {
        let coverage = target.tablet_coverage(T).unwrap();
        let expected = selector(seq, seq);
        assert_eq!(coverage.pending_seq_ranges(), &[expected.seq_range]);
        let cursor = coverage.backfill_cursor();
        assert_eq!(cursor.is_some(), page == 1);
        let pending = coverage.pending_time_ranges()[0];
        let window = source
            .plan_slice_window(T, expected.seq_range, pending, 100)
            .unwrap();
        assert_eq!(window, expected.time_range);
        let (header, chunks, more) = source
            .prepare_slice_export(&expected)
            .unwrap()
            .run_page(1, 64 * 1024, cursor.map(|c| c.after))
            .unwrap();
        let (header, chunks) =
            decode_logical_slice(&encode_logical_slice(&header, &chunks)).unwrap();
        assert_eq!(header.selector, expected);
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0].samples.len(), 1);
        assert_eq!(chunks[0].samples[0].origin.tablet_seq, seq);
        assert!(header
            .retry_ledger_entries
            .iter()
            .all(|e| e.receipt.tablet_seq <= TabletSeq(seq)));
        assert_eq!(more, page == 0);
        let epoch = target.tablet_fence_state(T).unwrap().installed_epoch;
        let staged = target
            .slice_part_writer(T, epoch, &chunks)
            .unwrap()
            .write_backfill_page(&header, &chunks, cursor, more)
            .unwrap();
        let milestone = target
            .install_backfill_page(&header, &chunks, staged, cursor, more)
            .unwrap();
        assert_eq!(milestone.fully_caught_up, !more);
        drop(target);
        disk = disk.crash_image().recover();
        target = open(&disk);
        let coverage = target.tablet_coverage(T).unwrap();
        assert_eq!(coverage.is_fully_caught_up(), !more);
        assert_eq!(coverage.backfill_cursor().is_some(), more);
        if more {
            assert!(target.prepare_slice_export(&expected).is_err());
        }
    }
    target
}

#[test]
fn versioned_cursor_survives_each_page_restart_and_a_second_copy() {
    let mut source = member(&CrashFs::new(), TabletRole::Primary);
    let epoch = Epoch(1);
    let id = append(&mut source, epoch, 1);
    append(&mut source, epoch, 2);
    source
        .advance_committed_seq(T, epoch, TabletSeq(2))
        .unwrap();
    let enrollment = source.export_enrollment(T, epoch).unwrap();
    let mut disk = CrashFs::new();
    let mut target = open(&disk);
    target.enable_catalog_v2();
    let coverage = CoverageManifest::new_enrolling_with_backfill(
        G,
        T,
        slots(),
        epoch,
        enrollment.cut,
        Some(CoverageManifest::ALL_TIME),
        NodeId(1),
    )
    .unwrap();
    target
        .register_tablet(
            TabletRegistration::backfilling_secondary(
                G,
                T,
                slots(),
                epoch,
                enrollment.cut,
                enrollment.max_local_by_slot,
                coverage,
            )
            .with_retry_ledger(enrollment.retry_ledger),
        )
        .unwrap();
    let full = selector(1, 2);
    for page in 0..4 {
        let cursor = target.tablet_coverage(T).unwrap().backfill_cursor();
        assert_eq!(cursor.is_some(), page > 0);
        let (header, chunks, more) = source
            .prepare_slice_export(&full)
            .unwrap()
            .run_page(1, 4096, cursor.map(|value| value.after))
            .unwrap();
        let (header, chunks) =
            decode_logical_slice(&encode_logical_slice(&header, &chunks)).unwrap();
        assert_eq!(chunks[0].samples.len(), 1);
        assert_eq!(chunks[0].samples[0].origin.tablet_seq, page % 2 + 1);
        assert_eq!(more, page < 3);
        assert!(target.install_logical_slice(&header, &chunks).is_err());
        let stage = |target: &mut Pool| target.slice_part_writer(T, epoch, &chunks).unwrap();
        assert!(stage(&mut target).write(&header, &chunks).is_err());
        assert!(stage(&mut target)
            .write_backfill_page(&header, &chunks, cursor, !more)
            .is_err());
        if let Some(mut wrong) = cursor {
            wrong.after.4 += 1;
            assert!(stage(&mut target)
                .write_backfill_page(&header, &chunks, Some(wrong), more)
                .is_err());
        }
        let staged = stage(&mut target)
            .write_backfill_page(&header, &chunks, cursor, more)
            .unwrap();
        assert!(target
            .install_staged_slice(&header, &chunks, staged)
            .is_err());
        let staged = stage(&mut target)
            .write_backfill_page(&header, &chunks, cursor, more)
            .unwrap();
        assert!(target
            .install_backfill_page(&header, &chunks, staged, cursor, !more)
            .is_err());
        assert_eq!(target.tablet_coverage(T).unwrap().backfill_cursor(), cursor);
        assert!(!target.tablet_coverage(T).unwrap().is_fully_caught_up());
        let staged = stage(&mut target)
            .write_backfill_page(&header, &chunks, cursor, more)
            .unwrap();
        let milestone = target
            .install_backfill_page(&header, &chunks, staged, cursor, more)
            .unwrap();
        assert_eq!(milestone.fully_caught_up, !more);
        drop(target);
        disk = disk.crash_image().recover();
        target = open(&disk);
        assert_eq!(
            target.tablet_coverage(T).unwrap().is_fully_caught_up(),
            !more
        );
    }
    check_cut(&target, id, epoch, 1);
    check_cut(&target, id, epoch, 2);
    let (header, chunks) = target.export_logical_slice(&full).unwrap();
    let last_disk = CrashFs::new();
    let mut learner = member(&last_disk, TabletRole::Learner);
    learner.install_logical_slice(&header, &chunks).unwrap();
    learner.promote_learner_to_secondary(T, epoch).unwrap();
    learner.promote_to_primary(T, Epoch(2)).unwrap();
    let last = open(&last_disk.crash_image().recover());
    check_cut(&last, id, epoch, 1);
    check_cut(&last, id, epoch, 2);
}

#[test]
fn retained_secondary_ahead_of_enrollment_can_restore_the_acknowledged_cut() {
    let mut primary = member(&CrashFs::new(), TabletRole::Primary);
    let fs = CrashFs::new();
    let mut secondary = member(&fs, TabletRole::Secondary);
    let id = append(&mut primary, Epoch(1), 1);
    replicate(&primary, &mut secondary, Epoch(1));
    primary
        .advance_committed_seq(T, Epoch(1), TabletSeq(1))
        .unwrap();

    // Lose the reply for the overwrite. Only the secondary committed it.
    append(&mut primary, Epoch(1), 2);
    replicate(&primary, &mut secondary, Epoch(1));
    assert_eq!(
        secondary.tablet_fence_state(T).unwrap().committed_seq,
        TabletSeq(2)
    );
    let shared = Mutex::new(secondary);
    let mut worker = OnlineMaintenance::default();
    worker.step_at_wall_ms(&shared, TS).unwrap();
    assert_eq!(worker.step_at_wall_ms(&shared, TS).unwrap().l0_splits, 1);
    let mut donor = shared.into_inner();
    donor.fence_tablet(T, Epoch(2)).unwrap();
    donor
        .mark_retained_source(T, Some(ReadWatermark::new(Epoch(1), TabletSeq(2))))
        .unwrap();
    let donor = open(&fs.crash_image().recover());

    primary.advance_incumbent_epoch(T, Epoch(2)).unwrap();
    let enrollment = primary.export_enrollment(T, Epoch(2)).unwrap();
    assert_eq!(enrollment.cut, TabletSeq(1));
    let disk = CrashFs::new();
    let mut target = open(&disk);
    target.enable_catalog_v2();
    let coverage = CoverageManifest::new_enrolling_with_backfill(
        G,
        T,
        slots(),
        Epoch(2),
        enrollment.cut,
        Some(CoverageManifest::ALL_TIME),
        NodeId(1),
    )
    .unwrap();
    target
        .register_tablet(
            TabletRegistration::backfilling_secondary(
                G,
                T,
                slots(),
                Epoch(2),
                enrollment.cut,
                enrollment.max_local_by_slot,
                coverage,
            )
            .with_retry_ledger(enrollment.retry_ledger),
        )
        .unwrap();
    // After losing the primary, the promoted interim replica has only the donor.
    target.promote_to_primary(T, Epoch(3)).unwrap();
    let mut target = fill_one_sequence(&donor, target, disk, 1);
    assert_eq!(
        target.tablet_fence_state(T).unwrap().committed_seq,
        TabletSeq(1)
    );
    check_cut(&target, id, Epoch(1), 1);
    assert!(target.is_durable_retry(T, S, SubBatchId(1), &[1; 32], Epoch(3)));
    assert!(!target.is_durable_retry(T, S, SubBatchId(2), &[2; 32], Epoch(3)));
}

#[test]
fn rejoin_copies_only_the_gap_while_a_newer_overwrite_is_already_visible() {
    let mut source = member(&CrashFs::new(), TabletRole::Primary);
    let disk = CrashFs::new();
    let mut target = member(&disk, TabletRole::Secondary);
    let id = append(&mut source, Epoch(1), 1);
    replicate(&source, &mut target, Epoch(1));
    source
        .advance_committed_seq(T, Epoch(1), TabletSeq(1))
        .unwrap();
    append(&mut source, Epoch(1), 2);
    source
        .advance_committed_seq(T, Epoch(1), TabletSeq(2))
        .unwrap();
    source.advance_incumbent_epoch(T, Epoch(2)).unwrap();
    let enrollment = source.export_enrollment(T, Epoch(2)).unwrap();
    assert!(target
        .rejoin_secondary(
            T,
            &Rejoin {
                epoch: Epoch(2),
                cut: enrollment.cut,
                authoritative: enrollment.lineage,
                max_local_by_slot: enrollment.max_local_by_slot,
                retry_ledger: enrollment.retry_ledger,
                source: NodeId(1),
            }
        )
        .unwrap());
    append(&mut source, Epoch(2), 3);
    replicate(&source, &mut target, Epoch(2));
    source
        .advance_committed_seq(T, Epoch(2), TabletSeq(3))
        .unwrap();
    let part = source.sim_step_checkpoint_l0().unwrap().pop().unwrap();
    source.sim_step_compact_l0_to_l1(part.part_id).unwrap();
    let target = fill_one_sequence(&source, target, disk, 2);
    check_cut(&target, id, Epoch(1), 1);
    check_cut(&target, id, Epoch(1), 2);
    check_cut(&target, id, Epoch(2), 3);
}
