// SPDX-License-Identifier: Apache-2.0
//! A process restart keeps the kernel cache. Only a subsequent power loss tests the ACK.

use hourwing_faultfs::{
    write_all_at, Action, CrashFs, FaultFs, File, Fs, Op, Open, PathMatch, Rule,
};
use hourwing_tablet_contract::{
    CanonicalLabel, CommittedReadView, ContractError, CoverageManifest, Epoch, NodeReplicateBatch,
    OriginSeq, ReadWatermark, SampleValue, ScopeGroupId, ScopeId, SeriesDef, SeriesId, SimClock,
    SlotId, SlotRange, SubBatchId, TabletId, TabletRegistration, TabletReplicateFrame, TabletRole,
    TabletSeq, TabletStorageEngine, TabletWalSegmentHeader, TimedSample,
};
use hourwing_tablet_contract::{
    Histogram, HistogramCounts, NodeWriteBatch, ResetHint, TabletWalHeader, TabletWriteSubBatch,
    WalFrameKind,
};
use hourwing_tablet_store::{
    scan_wal_segment, wal_segment_filename, PersistentTabletPool, SegmentScanOutcome,
    TabletPoolConfig,
};
use std::path::{Path, PathBuf};
use std::sync::Arc;

const ROOT: &str = "/wal-barrier";
const TABLET: TabletId = TabletId(1);
const EPOCH: Epoch = Epoch(1);
const SCOPE: ScopeId = ScopeId(2);

fn wal(seq: u64) -> PathBuf {
    Path::new(ROOT).join(wal_segment_filename(seq))
}

fn open<F: Fs>(fs: F) -> Result<PersistentTabletPool<F, SimClock>, ContractError> {
    PersistentTabletPool::open(
        fs,
        ROOT,
        Arc::new(SimClock::new(1_000)),
        TabletPoolConfig {
            max_wal_segment_bytes: 4096,
            ..TabletPoolConfig::default()
        },
    )
}

fn register<F: Fs>(pool: &mut PersistentTabletPool<F, SimClock>, id: TabletId) {
    let slots = SlotRange::new(0, 63).unwrap();
    pool.register_tablet(TabletRegistration::standard(
        ScopeGroupId::SHARED,
        id,
        slots,
        EPOCH,
        TabletRole::Secondary,
        CoverageManifest::new_full(ScopeGroupId::SHARED, id, slots, EPOCH),
    ))
    .unwrap();
}

fn batch(seq: u64) -> NodeReplicateBatch {
    let origin = OriginSeq::new(EPOCH, TabletSeq(seq), 0);
    let series_id = SeriesId::encode(SlotId(0), seq).unwrap();
    let def = SeriesDef::new(
        SCOPE,
        series_id,
        vec![CanonicalLabel::new("__name__", format!("metric_{seq}")).unwrap()],
        origin,
    )
    .unwrap();
    NodeReplicateBatch {
        frames: vec![TabletReplicateFrame {
            tablet_id: TABLET,
            epoch: EPOCH,
            tablet_seq: TabletSeq(seq),
            scope_id: SCOPE,
            sub_batch_id: SubBatchId(u128::from(seq)),
            payload_sha256: [seq as u8; 32],
            piggybacked_committed_seq: TabletSeq(seq),
            inline_series_defs: vec![def],
            samples: vec![TimedSample {
                series_id,
                timestamp_ms: 100,
                start_timestamp_ms: 0,
                value: SampleValue::Float(42.0),
                origin,
            }],
            exemplars: Vec::new(),
        }],
    }
}

#[test]
fn an_unknown_checksummed_segment_version_is_never_unlinked() {
    let fs = CrashFs::new();
    register(&mut open(fs.clone()).unwrap(), TABLET);
    let header = TabletWalSegmentHeader {
        segment_seq: 2,
        first_node_lsn: 1,
        format_version: TabletWalSegmentHeader::CURRENT_VERSION + 1,
    };
    let file = fs.open(&wal(2), Open::NEW).unwrap();
    header.write_durable(&file).unwrap();
    fs.sync_dir(Path::new(ROOT)).unwrap();
    drop(file);
    let cold = fs.crash_image().recover();
    assert!(matches!(
        open(cold.clone()),
        Err(ContractError::CorruptFormat(_))
    ));
    assert_eq!(
        cold.metadata(&wal(2)).unwrap().len,
        header.encode().len() as u64
    );
}

#[test]
fn a_checksummed_unsupported_record_cannot_erase_a_valid_successor() {
    for unsupported_header in [false, true] {
        unsupported_record(unsupported_header);
    }
}

fn unsupported_record(unsupported_header: bool) {
    let fs = CrashFs::new();
    register(&mut open(fs.clone()).unwrap(), TABLET);
    let file = fs.open(&wal(1), Open::RW).unwrap();
    let offset = file.metadata().unwrap().len;
    let mut frames = Vec::new();
    for (lsn, tag) in [(1u64, 0xff), (2, 4)] {
        let mut body = lsn.to_le_bytes().to_vec();
        body.extend_from_slice(&[tag, 0]);
        let header = TabletWalHeader::for_payload(
            TABLET,
            EPOCH,
            TabletSeq::ZERO,
            ScopeId::DEFAULT,
            WalFrameKind::CommittedWatermark,
            0,
            0,
            &body,
        )
        .unwrap();
        if lsn == 2 {
            hourwing_tablet_store::WalRecordPayload::decode_with_lsn(header, &body).unwrap();
        }
        header.encode_frame(&body, &mut frames).unwrap();
    }
    if unsupported_header {
        let (first, _) = frames.split_at_mut(hourwing_tablet_contract::TABLET_WAL_HEADER_LEN);
        first[28] = 0xff;
        let (body, checksum) = first.split_at_mut(first.len() - 4);
        checksum.copy_from_slice(&crc32c::crc32c(body).to_le_bytes());
    }
    write_all_at(&file, &frames, offset).unwrap();
    file.sync_all().unwrap();
    drop(file);
    let cold = fs.crash_image().recover();
    assert!(matches!(
        open(cold.clone()),
        Err(ContractError::CorruptFormat(_))
    ));
    let file = cold.open(&wal(1), Open::READ).unwrap();
    assert_eq!(file.metadata().unwrap().len, offset + frames.len() as u64);
    let mut retained = vec![0; frames.len()];
    hourwing_faultfs::read_exact_at(&file, &mut retained, offset).unwrap();
    assert_eq!(retained, frames);
}

fn custom_histogram(count: u32) -> SampleValue {
    let histogram = Histogram {
        schema: -53,
        zero_threshold: 0.0,
        sum: 0.0,
        reset_hint: ResetHint::Unknown,
        positive_spans: Vec::new(),
        negative_spans: Vec::new(),
        custom_values: (0..count).map(f64::from).collect(),
        counts: HistogramCounts::Integer {
            count: 0,
            zero_count: 0,
            positive_deltas: Vec::new(),
            negative_deltas: Vec::new(),
        },
    };
    histogram.validate().unwrap();
    SampleValue::Histogram(Arc::new(histogram))
}

#[test]
fn histogram_decoder_limit_is_enforced_before_either_replica_reserves_a_wal_slot() {
    for role in [TabletRole::Primary, TabletRole::Secondary] {
        let fs = CrashFs::with_limits(hourwing_faultfs::CrashLimits {
            max_file_bytes: 32 << 20,
            max_total_bytes: 64 << 20,
            ..Default::default()
        });
        let reopen = || {
            PersistentTabletPool::open(
                fs.clone(),
                ROOT,
                Arc::new(SimClock::new(1000)),
                TabletPoolConfig {
                    max_wal_segment_bytes: 32 << 20,
                    ..Default::default()
                },
            )
            .unwrap()
        };
        let mut pool = reopen();
        let slots = SlotRange::new(0, 63).unwrap();
        pool.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            TABLET,
            slots,
            EPOCH,
            role,
            CoverageManifest::new_full(ScopeGroupId::SHARED, TABLET, slots, EPOCH),
        ))
        .unwrap();
        for (seq, value, reject) in [
            (1, custom_histogram(65_537), true),
            (1, custom_histogram(65_536), false),
            (2, SampleValue::Float(42.0), false),
        ] {
            let mut request = batch(seq);
            let frame = &mut request.frames[0];
            let sample = &mut frame.samples[0];
            sample.value = value;
            let result = if role == TabletRole::Secondary {
                pool.apply_node_replicate_batch(request)
                    .results
                    .remove(0)
                    .map(|_| ())
            } else {
                let sub = TabletWriteSubBatch {
                    tablet_id: TABLET,
                    epoch: EPOCH,
                    scope_id: SCOPE,
                    sub_batch_id: frame.sub_batch_id,
                    payload_sha256: frame.payload_sha256,
                    series_defs: std::mem::take(&mut frame.inline_series_defs),
                    samples: vec![(sample.series_id, sample.timestamp_ms, sample.value.clone())],
                    exemplars: Vec::new(),
                };
                pool.submit_node_write_batch(NodeWriteBatch {
                    sub_batches: vec![sub],
                })
                .results
                .remove(0)
                .map(|_| ())
            };
            if reject {
                assert!(
                    matches!(result, Err(ContractError::InvalidArgument(_))),
                    "{role:?}: {result:?}"
                );
                assert!(!pool.is_poisoned());
                assert_eq!(
                    pool.tablet_fence_state(TABLET).unwrap().durable_seq,
                    TabletSeq::ZERO
                );
            } else {
                result.unwrap();
                if role == TabletRole::Primary {
                    pool.advance_committed_seq(TABLET, EPOCH, TabletSeq(seq))
                        .unwrap();
                }
            }
        }
        drop(pool);
        let pool = reopen();
        let fence = pool.tablet_fence_state(TABLET).unwrap();
        assert_eq!(fence.committed_seq, TabletSeq(2));
        assert_eq!(fence.durable_seq, TabletSeq(2));
        let view = pool
            .open_read_view(TABLET, SCOPE, ReadWatermark::new(EPOCH, TabletSeq(2)))
            .unwrap();
        for (seq, value) in [(1, custom_histogram(65_536)), (2, SampleValue::Float(42.0))] {
            let id = SeriesId::encode(SlotId(0), seq).unwrap();
            let rows = view
                .query_series_samples(id, CoverageManifest::ALL_TIME)
                .unwrap();
            assert_eq!(rows.len(), 1);
            assert!(rows[0].value == value);
        }
    }
}

fn fail_sync(fs: &CrashFs, op: Op, path: PathBuf) -> FaultFs<CrashFs> {
    let rule = Rule::once(op, PathMatch::Exact(path), Action::SyncFailure);
    FaultFs::new(fs.clone(), 1, vec![rule]).unwrap()
}

fn failed_replication() -> CrashFs {
    let fs = CrashFs::new();
    register(&mut open(fs.clone()).unwrap(), TABLET);
    let faulty = fail_sync(&fs, Op::SyncData, wal(1));
    let mut pool = open(faulty.clone()).unwrap();
    let failed = pool.apply_node_replicate_batch(batch(1));
    assert!(matches!(
        &failed.results[0],
        Err(ContractError::StorageIo(_))
    ));
    assert_eq!(faulty.faults().len(), 1);
    assert!(pool.is_poisoned());
    assert_eq!(
        pool.tablet_fence_state(TABLET).unwrap().durable_seq,
        TabletSeq::ZERO
    );
    drop(pool);

    // Confirm the exact counterexample: a complete, decodable frame exists only in cache.
    for (image, count) in [(fs.process_restart(), 1), (fs.crash_image().recover(), 0)] {
        let SegmentScanOutcome::Valid {
            records,
            had_torn_tail,
            ..
        } = scan_wal_segment(&image, &wal(1)).unwrap()
        else {
            panic!("the segment header was already durable");
        };
        assert!(!had_torn_tail);
        assert_eq!(records.len(), count);
    }
    fs.process_restart()
}

fn assert_recovered_retry(fs: &CrashFs) {
    let mut pool = open(fs.clone()).unwrap();
    let fence = pool.tablet_fence_state(TABLET).unwrap();
    assert_eq!(fence.durable_seq, TabletSeq::FIRST);
    assert_eq!(fence.committed_seq, TabletSeq::FIRST);
    let retry = batch(1);
    let samples = &retry.frames[0].samples;
    let view = pool
        .open_read_view(TABLET, SCOPE, ReadWatermark::new(EPOCH, TabletSeq::FIRST))
        .unwrap();
    assert_eq!(
        view.query_series_samples(samples[0].series_id, CoverageManifest::ALL_TIME)
            .unwrap(),
        *samples
    );

    // A duplicate must not repair the WAL as a side effect of the assertion.
    fs.start_recording(128).unwrap();
    let result = pool.apply_node_replicate_batch(retry);
    let ack = result.results[0].as_ref().unwrap();
    assert_eq!(ack.durable_seq, TabletSeq::FIRST);
    assert_eq!(ack.visible_committed_seq, TabletSeq::FIRST);
    assert_eq!(result.wal_sync_ops, 0);
    assert!(!fs
        .steps()
        .iter()
        .any(|s| matches!(s.op, Op::WriteAt | Op::SyncData | Op::SyncAll | Op::SyncDir)));
}

#[test]
fn failed_sync_then_process_restart_and_duplicate_ack_survives_power_loss() {
    let restarted = failed_replication();
    assert_recovered_retry(&restarted);
    assert_recovered_retry(&restarted.crash_image().recover());
}

#[test]
fn recovery_sync_failure_blocks_open_before_orphan_cleanup() {
    let fs = failed_replication();
    let orphan = Path::new(ROOT).join("orphan.tmp");
    fs.open(&orphan, Open::NEW).unwrap();
    let faulty = fail_sync(&fs, Op::SyncAll, wal(1));
    assert!(matches!(
        open(faulty.clone()),
        Err(ContractError::StorageIo(_))
    ));
    assert_eq!(faulty.faults().len(), 1);
    assert!(fs.metadata(&orphan).is_ok());
    let restarted = fs.process_restart();
    assert_recovered_retry(&restarted);
    assert_recovered_retry(&restarted.crash_image().recover());
}

#[test]
fn a_clean_tip_at_the_manifest_cut_can_hide_a_failed_truncation_sync() {
    let fs = CrashFs::new();
    register(&mut open(fs.clone()).unwrap(), TABLET);
    let file = fs.open(&wal(1), Open::RW).unwrap();
    let clean_len = file.metadata().unwrap().len;
    write_all_at(&file, &[0xff], clean_len).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let faulty = fail_sync(&fs, Op::SyncAll, wal(1));
    assert!(matches!(
        open(faulty.clone()),
        Err(ContractError::StorageIo(_))
    ));
    assert_eq!(faulty.faults().len(), 1);
    assert_eq!(fs.metadata(&wal(1)).unwrap().len, clean_len);
    assert_eq!(
        fs.crash_image().recover().metadata(&wal(1)).unwrap().len,
        clean_len + 1
    );

    let restarted = fs.process_restart();
    drop(open(restarted.clone()).unwrap());
    assert_eq!(
        restarted
            .crash_image()
            .recover()
            .metadata(&wal(1))
            .unwrap()
            .len,
        clean_len
    );
}

#[test]
fn initial_header_and_its_name_must_survive_without_a_manifest() {
    for (op, path) in [(Op::SyncData, wal(1)), (Op::SyncDir, ROOT.into())] {
        let fs = CrashFs::new();
        let faulty = fail_sync(&fs, op, path);
        assert!(matches!(
            open(faulty.clone()),
            Err(ContractError::StorageIo(_))
        ));
        assert_eq!(faulty.faults().len(), 1);
        assert!(!fs.crash_image().files().contains_key(&wal(1)));

        // The header is readable. A failed directory barrier must still block adoption.
        let live = fs.process_restart();
        let faulty = fail_sync(&live, Op::SyncDir, ROOT.into());
        assert!(matches!(
            open(faulty.clone()),
            Err(ContractError::StorageIo(_))
        ));
        assert_eq!(faulty.faults().len(), 1);
        assert!(!live.crash_image().files().contains_key(&wal(1)));

        let retry = live.process_restart();
        drop(open(retry.clone()).unwrap());
        // Inspect the crash image before open could silently create a fresh segment.
        let cold = retry.crash_image().recover();
        assert!(matches!(scan_wal_segment(&cold, &wal(1)).unwrap(),
            SegmentScanOutcome::Valid { records, had_torn_tail: false, .. } if records.is_empty()));
    }
}

#[test]
fn a_rotated_header_does_not_certify_the_preceding_cached_frame() {
    let fs = failed_replication();
    // Model an older process that adopted the frame and started a rotation before
    // publishing a new manifest. Even the second segment's header is cache-only.
    let header = TabletWalSegmentHeader {
        segment_seq: 2,
        first_node_lsn: 2,
        format_version: TabletWalSegmentHeader::CURRENT_VERSION,
    };
    write_all_at(&fs.open(&wal(2), Open::NEW).unwrap(), &header.encode(), 0).unwrap();
    for seq in [1, 2] {
        let faulty = fail_sync(&fs.process_restart(), Op::SyncAll, wal(seq));
        assert!(matches!(
            open(faulty.clone()),
            Err(ContractError::StorageIo(_))
        ));
        assert_eq!(faulty.faults().len(), 1);
    }
    let restarted = fs.process_restart();
    assert_recovered_retry(&restarted);
    let cold = restarted.crash_image().recover();
    assert!(matches!(scan_wal_segment(&cold, &wal(2)).unwrap(),
        SegmentScanOutcome::Valid { seg_header, .. } if seg_header == header));
    assert_recovered_retry(&cold);
}

#[test]
fn a_broken_closed_frame_stops_replay_before_reading_later_bodies_or_removing_a_torn_tip() {
    let fs = CrashFs::new();
    let mut pool = open(fs.clone()).unwrap();
    register(&mut pool, TABLET);
    for seq in 1..=3 {
        let mut request = batch(seq);
        request.frames[0].inline_series_defs[0]
            .canonical_labels
            .push(CanonicalLabel::new("pad", "x".repeat(5000)).unwrap());
        pool.apply_node_replicate_batch(request).results[0]
            .as_ref()
            .unwrap();
    }
    assert_eq!(pool.active_wal_segment_seq(), 3);
    drop(pool);
    let first = fs.open(&wal(1), Open::RW).unwrap();
    first.set_len(first.metadata().unwrap().len - 1).unwrap();
    first.sync_all().unwrap();
    let torn = fs.open(&wal(4), Open::NEW).unwrap();
    write_all_at(&torn, b"HWTB", 0).unwrap();
    torn.sync_all().unwrap();
    fs.sync_dir(Path::new(ROOT)).unwrap();
    let disk = fs.crash_image().recover();
    disk.start_recording(128).unwrap();
    assert!(matches!(
        open(disk.clone()),
        Err(ContractError::CorruptFormat(_))
    ));
    let steps = disk.steps();
    assert!(steps
        .iter()
        .any(|op| op.op == Op::ReadAt && op.path == wal(1)));
    assert!(!steps
        .iter()
        .any(|op| { op.op == Op::ReadAt && (op.path == wal(2) || op.path == wal(3)) }));
    assert_eq!(disk.metadata(&wal(4)).unwrap().len, 4);
}

#[test]
fn only_segments_with_post_manifest_records_and_the_tip_are_synced() {
    let fs = CrashFs::new();
    let mut pool = open(fs.clone()).unwrap();
    register(&mut pool, TABLET);
    for seq in 1..=5 {
        let mut write = batch(seq);
        if matches!(seq, 1 | 4) {
            write.frames[0].inline_series_defs[0]
                .canonical_labels
                .push(CanonicalLabel::new("pad", "x".repeat(5000)).unwrap());
        }
        assert!(pool.apply_node_replicate_batch(write).results[0].is_ok());
        if seq == 2 {
            // Persist the cut inside segment 2. Segment 1 stays live for staging replay.
            assert_eq!(pool.active_wal_segment_seq(), 2);
            register(&mut pool, TabletId(2));
        }
    }
    assert_eq!(pool.active_wal_segment_seq(), 4);
    drop(pool);

    let restarted = fs.process_restart();
    restarted.start_recording(128).unwrap();
    let recovered = open(restarted.clone()).unwrap();
    assert_eq!(
        recovered.tablet_fence_state(TABLET).unwrap().durable_seq,
        TabletSeq(5)
    );
    assert!(restarted.metadata(&wal(1)).is_ok());
    let steps = restarted.steps();
    let synced: Vec<_> = steps
        .iter()
        .filter(|s| {
            matches!(s.op, Op::SyncAll | Op::SyncData)
                && s.path.extension().is_some_and(|e| e == "log")
        })
        .map(|s| s.path.clone())
        .collect();
    assert_eq!(synced, [wal(2), wal(3), wal(4)]);
    let last_file = steps
        .iter()
        .rposition(|s| s.op == Op::SyncAll && s.path == wal(4))
        .unwrap();
    assert!(steps[last_file + 1..]
        .iter()
        .any(|s| s.op == Op::SyncDir && s.path == Path::new(ROOT)));
}
