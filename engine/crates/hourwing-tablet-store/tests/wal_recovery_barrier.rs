// SPDX-License-Identifier: Apache-2.0
//! A process restart keeps the kernel cache. Only a subsequent power loss tests the ACK.

use hourwing_faultfs::{
    write_all_at, Action, CrashFs, FaultFs, File, Fs, Op, Open, PathMatch, Rule,
};
use hourwing_tablet_contract::{
    CanonicalLabel, CommittedReadView, ContractError, CoverageManifest, Epoch, NodeId,
    NodeReplicateBatch, OriginSeq, ReadWatermark, SampleValue, ScopeGroupId, ScopeId, SeriesDef,
    SeriesId, SimClock, SimStepEngine, SlotId, SlotRange, SubBatchId, TabletId, TabletRegistration,
    TabletReplicateFrame, TabletRole, TabletSeq, TabletStorageEngine, TabletWalSegmentHeader,
    TimedSample, WAL_FLAG_COMPACT_FLOATS,
};
use hourwing_tablet_contract::{
    Histogram, HistogramCounts, NodeWriteBatch, ResetHint, TabletWalHeader, TabletWriteSubBatch,
    WalFrameKind,
};
use hourwing_tablet_store::{
    scan_wal_segment, wal_segment_filename, OnlineMaintenance, PersistentTabletPool, Rejoin,
    RoleChange, SegmentScanOutcome, TabletPoolConfig, COMPACT_FLOAT_MIN_BATCH,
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
    let expected_version = TabletWalSegmentHeader::CURRENT_VERSION + 1;
    let err = match open(cold.clone()) {
        Ok(_) => panic!("expected UnsupportedFormat on unknown WAL segment version"),
        Err(err) => err,
    };
    assert!(
        matches!(
            err,
            ContractError::UnsupportedFormat { found, .. } if found == expected_version
        ),
        "expected UnsupportedFormat({expected_version}), got {err:?}"
    );
    assert!(
        err.to_string().contains(&expected_version.to_string()),
        "error message must include version {expected_version}: {err}"
    );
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
    let err = match open(cold.clone()) {
        Ok(_) => panic!("expected fail-closed open on unsupported record"),
        Err(err) => err,
    };
    if unsupported_header {
        assert!(
            matches!(err, ContractError::UnsupportedFormat { found: 0xff, .. }),
            "expected UnsupportedFormat(255), got {err:?}"
        );
        assert!(
            err.to_string().contains("255"),
            "error message must include unknown kind 255: {err}"
        );
    } else {
        assert!(
            matches!(err, ContractError::CorruptFormat(_)),
            "expected CorruptFormat, got {err:?}"
        );
    }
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

#[test]
fn multi_tablet_primary_batch_emits_compact_frames_never_kind6_and_recovers() {
    let fs = CrashFs::new();
    let open_big_wal = |f: CrashFs| {
        PersistentTabletPool::open(
            f,
            ROOT,
            Arc::new(SimClock::new(1_000)),
            TabletPoolConfig {
                max_wal_segment_bytes: 1024 * 1024,
                ..TabletPoolConfig::default()
            },
        )
    };
    let mut pool = open_big_wal(fs.clone()).unwrap();
    let tablet_count = 4u64;
    let rows_per_tablet = 64u64;
    for t in 1..=tablet_count {
        let lo = ((t - 1) * 16) as u16;
        let hi = lo + 15;
        let slots = SlotRange::new(lo, hi).unwrap();
        pool.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            TabletId(t),
            slots,
            EPOCH,
            TabletRole::Primary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(t), slots, EPOCH),
        ))
        .unwrap();
    }

    // Define 64 series per tablet first.
    let define_batch = NodeWriteBatch {
        sub_batches: (1..=tablet_count)
            .map(|t| {
                let mut defs = Vec::new();
                let mut samples = Vec::new();
                for j in 0..rows_per_tablet {
                    let slot = SlotId(((t - 1) * 16 + (j / 4)) as u16);
                    let sid = SeriesId::encode(slot, (j % 4) + 1).unwrap();
                    defs.push(
                        SeriesDef::new(
                            SCOPE,
                            sid,
                            vec![
                                CanonicalLabel::new("__name__", "coalesced_metric").unwrap(),
                                CanonicalLabel::new("j", j.to_string()).unwrap(),
                                CanonicalLabel::new("t", t.to_string()).unwrap(),
                            ],
                            OriginSeq::ZERO,
                        )
                        .unwrap(),
                    );
                    samples.push((sid, 1_000, SampleValue::Float((t * 100 + j) as f64)));
                }
                TabletWriteSubBatch {
                    tablet_id: TabletId(t),
                    epoch: EPOCH,
                    scope_id: SCOPE,
                    sub_batch_id: SubBatchId(u128::from(t)),
                    payload_sha256: [t as u8; 32],
                    series_defs: defs,
                    samples,
                    exemplars: Vec::new(),
                }
            })
            .collect(),
    };
    let define_out = pool.submit_node_write_batch(define_batch);
    assert!(define_out.results.iter().all(Result::is_ok));

    // Steady-state multi-tablet float batch: v0.1.0 writes single-record compact frames (never kind 6).
    let steady_batch = NodeWriteBatch {
        sub_batches: (1..=tablet_count)
            .map(|t| {
                let samples = (0..rows_per_tablet)
                    .map(|j| {
                        let slot = SlotId(((t - 1) * 16 + (j / 4)) as u16);
                        let sid = SeriesId::encode(slot, (j % 4) + 1).unwrap();
                        (sid, 2_000, SampleValue::Float((t * 1000 + j) as f64 + 0.5))
                    })
                    .collect();
                TabletWriteSubBatch {
                    tablet_id: TabletId(t),
                    epoch: EPOCH,
                    scope_id: SCOPE,
                    sub_batch_id: SubBatchId(1_000 + u128::from(t)),
                    payload_sha256: [(t + 10) as u8; 32],
                    series_defs: Vec::new(),
                    samples,
                    exemplars: Vec::new(),
                }
            })
            .collect(),
    };
    let steady_out = pool.submit_node_write_batch(steady_batch.clone());
    assert!(steady_out.results.iter().all(Result::is_ok));
    for t in 1..=tablet_count {
        pool.advance_committed_seq(TabletId(t), EPOCH, TabletSeq(2))
            .unwrap();
    }
    drop(pool);

    // Inspect raw WAL segment on disk: assert 0 WalFrameKind::CoalescedBatch frames and
    // 1 single-tablet compact Samples frame per tablet.
    let seg_path = wal(1);
    let raw_file = fs.open(&seg_path, Open::READ).unwrap();
    let raw_len = raw_file.metadata().unwrap().len as usize;
    let mut raw_bytes = vec![0u8; raw_len];
    hourwing_faultfs::read_exact_at(&raw_file, &mut raw_bytes, 0).unwrap();
    drop(raw_file);
    let mut cursor = hourwing_tablet_contract::WAL_SEGMENT_HEADER_LEN;
    let mut coalesced_frames = 0usize;
    let mut compact_samples_frames = 0usize;
    while cursor < raw_bytes.len() {
        let (hdr, _, consumed) = TabletWalHeader::decode_frame(&raw_bytes[cursor..]).unwrap();
        if hdr.kind == WalFrameKind::CoalescedBatch {
            coalesced_frames += 1;
        }
        if hdr.kind == WalFrameKind::Samples && hdr.flags == WAL_FLAG_COMPACT_FLOATS {
            compact_samples_frames += 1;
            assert_eq!(hdr.ordinal_count, rows_per_tablet as u32);
        }
        cursor += consumed;
    }
    assert_eq!(
        coalesced_frames, 0,
        "production writes must emit 0 CoalescedBatch (kind 6) frames"
    );
    assert_eq!(
        compact_samples_frames, tablet_count as usize,
        "expected 1 compact Samples frame per tablet on disk"
    );

    // Append a torn tail after the durable bytes and simulate sudden power loss.
    let rw = fs.open(&seg_path, Open::RW).unwrap();
    write_all_at(&rw, &[0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02], raw_len as u64).unwrap();
    rw.sync_data().unwrap();
    drop(rw);

    let cold = fs.crash_image().recover();
    let mut recovered = open_big_wal(cold).unwrap();
    for t in 1..=tablet_count {
        let fence = recovered.tablet_fence_state(TabletId(t)).unwrap();
        assert_eq!(fence.durable_seq, TabletSeq(2));
        assert_eq!(fence.committed_seq, TabletSeq(2));
        let view = recovered
            .open_read_view(TabletId(t), SCOPE, ReadWatermark::new(EPOCH, TabletSeq(2)))
            .unwrap();
        for j in 0..rows_per_tablet {
            let slot = SlotId(((t - 1) * 16 + (j / 4)) as u16);
            let sid = SeriesId::encode(slot, (j % 4) + 1).unwrap();
            let rows = view
                .query_series_samples(sid, CoverageManifest::ALL_TIME)
                .unwrap();
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[1].timestamp_ms, 2_000);
            assert_eq!(
                rows[1].value,
                SampleValue::Float((t * 1000 + j) as f64 + 0.5)
            );
        }
    }

    // RetryLedger idempotency after cold recovery from CoalescedBatch super-frame.
    let replay_out = recovered.submit_node_write_batch(steady_batch);
    for (idx, res) in replay_out.results.into_iter().enumerate() {
        let ack = res.unwrap();
        assert!(
            ack.deduplicated_from_ledger,
            "tablet {} should dedup from ledger",
            idx + 1
        );
        assert_eq!(ack.receipt.tablet_seq, TabletSeq(2));
    }
}

#[test]
fn multi_tablet_secondary_batch_emits_compact_frames_never_kind6_and_recovers_cleanly() {
    let fs = CrashFs::new();
    let open_big_wal = |f: CrashFs| {
        PersistentTabletPool::open(
            f,
            ROOT,
            Arc::new(SimClock::new(1_000)),
            TabletPoolConfig {
                max_wal_segment_bytes: 1024 * 1024,
                ..TabletPoolConfig::default()
            },
        )
    };
    let mut pool = open_big_wal(fs.clone()).unwrap();
    let tablet_count = 4u64;
    let rows_per_tablet = 64u64;
    for t in 1..=tablet_count {
        let lo = ((t - 1) * 16) as u16;
        let hi = lo + 15;
        let slots = SlotRange::new(lo, hi).unwrap();
        pool.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            TabletId(t),
            slots,
            EPOCH,
            TabletRole::Secondary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(t), slots, EPOCH),
        ))
        .unwrap();
    }

    // Seq 1: register series definitions on each secondary tablet.
    let seq1 = NodeReplicateBatch {
        frames: (1..=tablet_count)
            .map(|t| {
                let origin = OriginSeq::new(EPOCH, TabletSeq(1), 0);
                let mut defs = Vec::new();
                let mut samples = Vec::new();
                for j in 0..rows_per_tablet {
                    let slot = SlotId(((t - 1) * 16 + (j / 4)) as u16);
                    let sid = SeriesId::encode(slot, (j % 4) + 1).unwrap();
                    defs.push(
                        SeriesDef::new(
                            SCOPE,
                            sid,
                            vec![
                                CanonicalLabel::new("__name__", "sec_coalesced").unwrap(),
                                CanonicalLabel::new("j", j.to_string()).unwrap(),
                                CanonicalLabel::new("t", t.to_string()).unwrap(),
                            ],
                            origin,
                        )
                        .unwrap(),
                    );
                    samples.push(TimedSample {
                        series_id: sid,
                        timestamp_ms: 1_000,
                        start_timestamp_ms: 0,
                        value: SampleValue::Float((t * 100 + j) as f64),
                        origin,
                    });
                }
                TabletReplicateFrame {
                    tablet_id: TabletId(t),
                    epoch: EPOCH,
                    tablet_seq: TabletSeq(1),
                    scope_id: SCOPE,
                    sub_batch_id: SubBatchId(u128::from(t)),
                    payload_sha256: [t as u8; 32],
                    piggybacked_committed_seq: TabletSeq(1),
                    inline_series_defs: defs,
                    samples,
                    exemplars: Vec::new(),
                }
            })
            .collect(),
    };
    assert!(pool
        .apply_node_replicate_batch(seq1)
        .results
        .iter()
        .all(Result::is_ok));

    // Seq 2: homogeneous float replication across 4 tablets -> 4 compact Samples frames, 0 kind 6.
    let seq2 = NodeReplicateBatch {
        frames: (1..=tablet_count)
            .map(|t| {
                let origin = OriginSeq::new(EPOCH, TabletSeq(2), 0);
                let samples = (0..rows_per_tablet)
                    .map(|j| {
                        let slot = SlotId(((t - 1) * 16 + (j / 4)) as u16);
                        let sid = SeriesId::encode(slot, (j % 4) + 1).unwrap();
                        TimedSample {
                            series_id: sid,
                            timestamp_ms: 2_000,
                            start_timestamp_ms: 0,
                            value: SampleValue::Float((t * 2000 + j) as f64 + 0.25),
                            origin,
                        }
                    })
                    .collect();
                TabletReplicateFrame {
                    tablet_id: TabletId(t),
                    epoch: EPOCH,
                    tablet_seq: TabletSeq(2),
                    scope_id: SCOPE,
                    sub_batch_id: SubBatchId(2_000 + u128::from(t)),
                    payload_sha256: [(t + 20) as u8; 32],
                    piggybacked_committed_seq: TabletSeq(2),
                    inline_series_defs: Vec::new(),
                    samples,
                    exemplars: Vec::new(),
                }
            })
            .collect(),
    };
    assert!(pool
        .apply_node_replicate_batch(seq2)
        .results
        .iter()
        .all(Result::is_ok));
    drop(pool);

    // Assert 0 CoalescedBatch frames and 4 compact single-tablet Samples frames on disk.
    let seg_path = wal(1);
    let raw_file = fs.open(&seg_path, Open::READ).unwrap();
    let raw_len = raw_file.metadata().unwrap().len as usize;
    let mut raw_bytes = vec![0u8; raw_len];
    hourwing_faultfs::read_exact_at(&raw_file, &mut raw_bytes, 0).unwrap();
    drop(raw_file);
    let mut cursor = hourwing_tablet_contract::WAL_SEGMENT_HEADER_LEN;
    let mut coalesced_frames = 0usize;
    let mut compact_samples_frames = 0usize;
    while cursor < raw_bytes.len() {
        let (hdr, _, consumed) = TabletWalHeader::decode_frame(&raw_bytes[cursor..]).unwrap();
        if hdr.kind == WalFrameKind::CoalescedBatch {
            coalesced_frames += 1;
        }
        if hdr.kind == WalFrameKind::Samples && hdr.flags == WAL_FLAG_COMPACT_FLOATS {
            compact_samples_frames += 1;
            assert_eq!(hdr.ordinal_count, rows_per_tablet as u32);
        }
        cursor += consumed;
    }
    assert_eq!(coalesced_frames, 0);
    assert_eq!(compact_samples_frames, tablet_count as usize);

    let cold = fs.crash_image().recover();
    let recovered = open_big_wal(cold).unwrap();
    for t in 1..=tablet_count {
        let fence = recovered.tablet_fence_state(TabletId(t)).unwrap();
        assert_eq!(fence.durable_seq, TabletSeq(2));
        assert_eq!(fence.committed_seq, TabletSeq(2));
        let view = recovered
            .open_read_view(TabletId(t), SCOPE, ReadWatermark::new(EPOCH, TabletSeq(2)))
            .unwrap();
        let sid = SeriesId::encode(SlotId(((t - 1) * 16) as u16), 1).unwrap();
        let rows = view
            .query_series_samples(sid, CoverageManifest::ALL_TIME)
            .unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[1].value, SampleValue::Float((t * 2000) as f64 + 0.25));
    }
}

fn open_with_wal_limit<F: Fs>(
    fs: F,
    max_wal_segment_bytes: u64,
) -> Result<PersistentTabletPool<F, SimClock>, ContractError> {
    PersistentTabletPool::open(
        fs,
        ROOT,
        Arc::new(SimClock::new(1_000)),
        TabletPoolConfig {
            max_wal_segment_bytes,
            ..TabletPoolConfig::default()
        },
    )
}

fn register_tablets_with_role<F: Fs>(
    pool: &mut PersistentTabletPool<F, SimClock>,
    tablet_count: u64,
    role: TabletRole,
) {
    for t in 1..=tablet_count {
        let lo = ((t - 1) * 16) as u16;
        let hi = lo + 15;
        let slots = SlotRange::new(lo, hi).unwrap();
        pool.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            TabletId(t),
            slots,
            EPOCH,
            role,
            CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(t), slots, EPOCH),
        ))
        .unwrap();
    }
}

fn series_id_for(tablet: u64, row_idx: u64) -> SeriesId {
    let slot = SlotId(((tablet - 1) * 16 + (row_idx / 4)) as u16);
    SeriesId::encode(slot, (row_idx % 4) + 1).unwrap()
}

fn primary_define_batch(
    tablets: &[u64],
    rows_per_tablet: u64,
    scope: ScopeId,
    ts: i64,
    sb_base: u128,
) -> NodeWriteBatch {
    NodeWriteBatch {
        sub_batches: tablets
            .iter()
            .map(|&t| {
                let mut defs = Vec::new();
                let mut samples = Vec::new();
                for j in 0..rows_per_tablet {
                    let sid = series_id_for(t, j);
                    defs.push(
                        SeriesDef::new(
                            scope,
                            sid,
                            vec![
                                CanonicalLabel::new("__name__", "w2b_metric").unwrap(),
                                CanonicalLabel::new("j", j.to_string()).unwrap(),
                                CanonicalLabel::new("t", t.to_string()).unwrap(),
                            ],
                            OriginSeq::ZERO,
                        )
                        .unwrap(),
                    );
                    samples.push((sid, ts, SampleValue::Float((t * 100 + j) as f64)));
                }
                TabletWriteSubBatch {
                    tablet_id: TabletId(t),
                    epoch: EPOCH,
                    scope_id: scope,
                    sub_batch_id: SubBatchId(sb_base + u128::from(t)),
                    payload_sha256: [(t as u8).wrapping_add(sb_base as u8); 32],
                    series_defs: defs,
                    samples,
                    exemplars: Vec::new(),
                }
            })
            .collect(),
    }
}

fn primary_steady_batch(
    tablets: &[u64],
    rows_per_tablet: u64,
    scope: ScopeId,
    epoch: Epoch,
    ts: i64,
    sb_base: u128,
    val_scale: f64,
) -> NodeWriteBatch {
    NodeWriteBatch {
        sub_batches: tablets
            .iter()
            .map(|&t| {
                let samples = (0..rows_per_tablet)
                    .map(|j| {
                        let sid = series_id_for(t, j);
                        (
                            sid,
                            ts,
                            SampleValue::Float((t * 1000 + j) as f64 * val_scale),
                        )
                    })
                    .collect();
                TabletWriteSubBatch {
                    tablet_id: TabletId(t),
                    epoch,
                    scope_id: scope,
                    sub_batch_id: SubBatchId(sb_base + u128::from(t)),
                    payload_sha256: [(t as u8).wrapping_add(sb_base as u8); 32],
                    series_defs: Vec::new(),
                    samples,
                    exemplars: Vec::new(),
                }
            })
            .collect(),
    }
}

fn read_raw_wal(fs: &CrashFs, seg_seq: u64) -> Vec<u8> {
    let path = wal(seg_seq);
    let file = fs.open(&path, Open::READ).unwrap();
    let len = file.metadata().unwrap().len as usize;
    let mut bytes = vec![0u8; len];
    hourwing_faultfs::read_exact_at(&file, &mut bytes, 0).unwrap();
    bytes
}

fn list_raw_frames(raw_bytes: &[u8]) -> Vec<(usize, usize, TabletWalHeader)> {
    let mut cursor = hourwing_tablet_contract::WAL_SEGMENT_HEADER_LEN;
    let mut out = Vec::new();
    while cursor < raw_bytes.len() {
        let (hdr, _, consumed) = TabletWalHeader::decode_frame(&raw_bytes[cursor..]).unwrap();
        out.push((cursor, cursor + consumed, hdr));
        cursor += consumed;
    }
    assert_eq!(cursor, raw_bytes.len());
    out
}

fn next_wal_lsn(fs: &CrashFs, seg_seq: u64) -> u64 {
    let path = wal(seg_seq);
    let file = fs.open(&path, Open::READ).unwrap();
    let seg_hdr = TabletWalSegmentHeader::read_from(&file).unwrap();
    drop(file);
    let SegmentScanOutcome::Valid { records, .. } = scan_wal_segment(fs, &path).unwrap() else {
        panic!("expected valid WAL segment {seg_seq}");
    };
    seg_hdr.first_node_lsn + records.len() as u64
}

fn append_raw_wal_frame(fs: &CrashFs, seg_seq: u64, frame: &[u8]) {
    let path = wal(seg_seq);
    let file = fs.open(&path, Open::RW).unwrap();
    let len = file.metadata().unwrap().len;
    write_all_at(&file, frame, len).unwrap();
    file.sync_all().unwrap();
}

struct LegacyCoalescedPrimarySub {
    tablet_id: TabletId,
    epoch: Epoch,
    tablet_seq: TabletSeq,
    sub_batch_id: SubBatchId,
    payload_sha256: [u8; 32],
    rows: Vec<(SeriesId, f64)>,
}

struct LegacyCoalescedSecondarySub {
    tablet_id: TabletId,
    epoch: Epoch,
    tablet_seq: TabletSeq,
    piggybacked_committed_seq: TabletSeq,
    origin_epoch: Epoch,
    origin_seq: TabletSeq,
    sub_batch_id: SubBatchId,
    payload_sha256: [u8; 32],
    rows: Vec<(SeriesId, f64)>,
}

/// Test-only raw wire encoder for legacy `WalFrameKind::CoalescedBatch` (kind 6) frames.
/// Production `hourwing-tablet-contract` intentionally rejects kind-6 encoding under `cfg(not(test))`;
/// integration tests construct on-disk compatibility fixtures directly with this helper.
#[allow(clippy::too_many_arguments)]
fn encode_legacy_kind6_frame_for_test(
    tablet_id: TabletId,
    epoch: Epoch,
    tablet_seq: TabletSeq,
    scope_id: ScopeId,
    flags: u8,
    ordinal_count: u32,
    body: &[u8],
) -> Vec<u8> {
    let mut frame =
        Vec::with_capacity(hourwing_tablet_contract::TABLET_WAL_HEADER_LEN + body.len());
    let mut hdr = [0u8; hourwing_tablet_contract::TABLET_WAL_HEADER_LEN];
    hdr[0..8].copy_from_slice(&tablet_id.0.to_le_bytes());
    hdr[8..16].copy_from_slice(&epoch.0.to_le_bytes());
    hdr[16..24].copy_from_slice(&tablet_seq.0.to_le_bytes());
    hdr[24..28].copy_from_slice(&scope_id.0.to_le_bytes());
    hdr[28] = WalFrameKind::CoalescedBatch as u8;
    hdr[29] = flags;
    hdr[30..32].copy_from_slice(&0u16.to_le_bytes());
    hdr[32..36].copy_from_slice(&ordinal_count.to_le_bytes());
    hdr[36..40].copy_from_slice(&(body.len() as u32).to_le_bytes());
    let payload_crc = crc32c::crc32c(body);
    hdr[40..44].copy_from_slice(&payload_crc.to_le_bytes());
    let header_crc = crc32c::crc32c(&hdr[0..44]);
    hdr[44..48].copy_from_slice(&header_crc.to_le_bytes());
    frame.extend_from_slice(&hdr);
    frame.extend_from_slice(body);
    frame
}

/// Test-only encoder constructing early-dev `WalFrameKind::CoalescedBatch` (kind 6) primary
/// super-frames directly on disk to verify read/recovery/GC compatibility after write-path
/// emission is disabled in `v0.1.0`.
fn encode_legacy_coalesced_primary_frame(
    base_node_lsn: u64,
    scope_id: ScopeId,
    recorded_at_ms: u64,
    timestamp_ms: i64,
    start_timestamp_ms: i64,
    entries: &[LegacyCoalescedPrimarySub],
) -> Vec<u8> {
    use hourwing_encoding::varint::{put_uvarint, put_varint};
    assert!(entries.len() >= 2);
    let mut body = Vec::new();
    body.extend_from_slice(&base_node_lsn.to_le_bytes());
    body.push(1u8);
    put_uvarint(&mut body, entries.len() as u64);
    put_uvarint(&mut body, recorded_at_ms);
    put_varint(&mut body, timestamp_ms);
    put_varint(&mut body, start_timestamp_ms);
    let mut total_samples = 0u32;
    for entry in entries {
        total_samples += entry.rows.len() as u32;
        put_uvarint(&mut body, entry.tablet_id.0);
        put_uvarint(&mut body, entry.epoch.0);
        put_uvarint(&mut body, entry.tablet_seq.0);
        body.extend_from_slice(&entry.sub_batch_id.to_le_bytes());
        body.extend_from_slice(&entry.payload_sha256);
        put_uvarint(&mut body, entry.rows.len() as u64);
        for &(sid, val) in &entry.rows {
            body.extend_from_slice(&sid.slot().0.to_le_bytes());
            put_uvarint(&mut body, sid.local());
            body.extend_from_slice(&val.to_bits().to_le_bytes());
        }
    }
    let first = &entries[0];
    encode_legacy_kind6_frame_for_test(
        first.tablet_id,
        first.epoch,
        first.tablet_seq,
        scope_id,
        WAL_FLAG_COMPACT_FLOATS,
        total_samples,
        &body,
    )
}

/// Test-only encoder constructing early-dev `WalFrameKind::CoalescedBatch` (kind 6) secondary
/// super-frames directly on disk for read/recovery compatibility tests.
fn encode_legacy_coalesced_secondary_frame(
    base_node_lsn: u64,
    scope_id: ScopeId,
    recorded_at_ms: u64,
    timestamp_ms: i64,
    start_timestamp_ms: i64,
    entries: &[LegacyCoalescedSecondarySub],
) -> Vec<u8> {
    use hourwing_encoding::varint::{put_uvarint, put_varint};
    assert!(entries.len() >= 2);
    let mut body = Vec::new();
    body.extend_from_slice(&base_node_lsn.to_le_bytes());
    body.push(2u8);
    put_uvarint(&mut body, entries.len() as u64);
    put_uvarint(&mut body, recorded_at_ms);
    put_varint(&mut body, timestamp_ms);
    put_varint(&mut body, start_timestamp_ms);
    let mut total_samples = 0u32;
    for entry in entries {
        total_samples += entry.rows.len() as u32;
        put_uvarint(&mut body, entry.tablet_id.0);
        put_uvarint(&mut body, entry.epoch.0);
        put_uvarint(&mut body, entry.tablet_seq.0);
        put_uvarint(&mut body, entry.piggybacked_committed_seq.0);
        put_uvarint(&mut body, entry.origin_epoch.0);
        put_uvarint(&mut body, entry.origin_seq.0);
        body.extend_from_slice(&entry.sub_batch_id.to_le_bytes());
        body.extend_from_slice(&entry.payload_sha256);
        put_uvarint(&mut body, entry.rows.len() as u64);
        for &(sid, val) in &entry.rows {
            body.extend_from_slice(&sid.slot().0.to_le_bytes());
            put_uvarint(&mut body, sid.local());
            body.extend_from_slice(&val.to_bits().to_le_bytes());
        }
    }
    let first = &entries[0];
    encode_legacy_kind6_frame_for_test(
        first.tablet_id,
        first.epoch,
        first.tablet_seq,
        scope_id,
        WAL_FLAG_COMPACT_FLOATS,
        total_samples,
        &body,
    )
}

#[test]
fn legacy_segment_fixed_frames_open_append_regular_frames_and_recover_after_power_loss() {
    // Hardcoded legacy frames for segment 2 starting at first_node_lsn = 5:
    // - LSN 5: legacy full-row PrimaryWrite (kind=2, flags=0) for TabletId(1) seq=2, (SlotId(0), 1) -> 11.5 @ ts=2000
    // - LSN 6: legacy compact PrimaryWrite (kind=2, flags=4) for TabletId(2) seq=2, (SlotId(16), 1) -> 22.5 @ ts=2000
    const GOLDEN_CONTINUE_LEGACY_FULL_T1: &[u8] = &[
        0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x02, 0x00,
        0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x4d, 0x00, 0x00, 0x00, 0x89, 0x5f, 0x35, 0xa0, 0xb3,
        0x5d, 0x83, 0xc9, 0x05, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0xe8, 0x07, 0xf5,
        0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x51, 0x51, 0x51, 0x51, 0x51, 0x51, 0x51, 0x51, 0x51, 0x51, 0x51, 0x51, 0x51, 0x51, 0x51,
        0x51, 0x51, 0x51, 0x51, 0x51, 0x51, 0x51, 0x51, 0x51, 0x51, 0x51, 0x51, 0x51, 0x51, 0x51,
        0x51, 0x51, 0x00, 0x01, 0x01, 0xa0, 0x1f, 0x00, 0x01, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x27, 0x40,
    ];
    const GOLDEN_CONTINUE_LEGACY_COMPACT_T2: &[u8] = &[
        0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x02, 0x04,
        0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x4e, 0x00, 0x00, 0x00, 0x3c, 0x58, 0x6a, 0x00, 0x1b,
        0x2f, 0x75, 0x12, 0x06, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0xe8, 0x07, 0xf6,
        0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x52, 0x52, 0x52, 0x52, 0x52, 0x52, 0x52, 0x52, 0x52, 0x52, 0x52, 0x52, 0x52, 0x52, 0x52,
        0x52, 0x52, 0x52, 0x52, 0x52, 0x52, 0x52, 0x52, 0x52, 0x52, 0x52, 0x52, 0x52, 0x52, 0x52,
        0x52, 0x52, 0x00, 0x01, 0xa0, 0x1f, 0x00, 0x01, 0x02, 0x00, 0x10, 0x00, 0x01, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x80, 0x36, 0x40,
    ];

    let fs = CrashFs::new();
    let rows_per_tablet = COMPACT_FLOAT_MIN_BATCH as u64;
    {
        let mut pool = open_with_wal_limit(fs.clone(), 1024 * 1024).unwrap();
        register_tablets_with_role(&mut pool, 2, TabletRole::Primary);
        let def_out = pool.submit_node_write_batch(primary_define_batch(
            &[1, 2],
            rows_per_tablet,
            SCOPE,
            1_000,
            10,
        ));
        assert!(def_out.results.iter().all(Result::is_ok));
        pool.advance_committed_seq(TabletId(1), EPOCH, TabletSeq(1))
            .unwrap();
        pool.advance_committed_seq(TabletId(2), EPOCH, TabletSeq(1))
            .unwrap();
        pool.sim_step_checkpoint_l0().unwrap();
        assert_eq!(pool.active_wal_segment_seq(), 2);
    }

    // Write the two hardcoded legacy frames directly into segment 2 after its 32-byte header.
    let seg2 = wal(2);
    let file = fs.open(&seg2, Open::RW).unwrap();
    let seg_hdr = TabletWalSegmentHeader::read_from(&file).unwrap();
    assert_eq!(seg_hdr.segment_seq, 2);
    assert_eq!(seg_hdr.first_node_lsn, 5);
    assert_eq!(
        file.metadata().unwrap().len,
        hourwing_tablet_contract::WAL_SEGMENT_HEADER_LEN as u64
    );
    let mut legacy_bytes = Vec::new();
    legacy_bytes.extend_from_slice(GOLDEN_CONTINUE_LEGACY_FULL_T1);
    legacy_bytes.extend_from_slice(GOLDEN_CONTINUE_LEGACY_COMPACT_T2);
    write_all_at(
        &file,
        &legacy_bytes,
        hourwing_tablet_contract::WAL_SEGMENT_HEADER_LEN as u64,
    )
    .unwrap();
    file.sync_all().unwrap();
    drop(file);

    // Open with the current build, confirm legacy frames recovered, and append a CoalescedBatch super-frame.
    let after_legacy = fs.crash_image().recover();
    let mut pool = open_with_wal_limit(after_legacy.clone(), 1024 * 1024).unwrap();
    assert_eq!(pool.active_wal_segment_seq(), 2);
    for t in [1u64, 2] {
        let fence = pool.tablet_fence_state(TabletId(t)).unwrap();
        assert_eq!(fence.durable_seq, TabletSeq(2));
        assert_eq!(fence.committed_seq, TabletSeq(1));
    }

    let steady = primary_steady_batch(&[1, 2], rows_per_tablet, SCOPE, EPOCH, 3_000, 3_000, 0.5);
    let steady_out = pool.submit_node_write_batch(steady);
    assert!(steady_out.results.iter().all(Result::is_ok));
    pool.advance_committed_seq(TabletId(1), EPOCH, TabletSeq(3))
        .unwrap();
    pool.advance_committed_seq(TabletId(2), EPOCH, TabletSeq(3))
        .unwrap();
    drop(pool);

    // Verify segment 2 on disk contains the legacy full-row frame, legacy compact frame,
    // and two new single-tablet compact Samples frames (0 CoalescedBatch frames).
    let raw = read_raw_wal(&after_legacy, 2);
    let frames = list_raw_frames(&raw);
    assert_eq!(frames.len(), 6);
    assert_eq!(
        (frames[0].2.kind, frames[0].2.flags),
        (WalFrameKind::Samples, 0)
    );
    assert_eq!(
        (frames[1].2.kind, frames[1].2.flags),
        (WalFrameKind::Samples, WAL_FLAG_COMPACT_FLOATS)
    );
    assert_eq!(
        (
            frames[2].2.kind,
            frames[2].2.flags,
            frames[2].2.ordinal_count
        ),
        (
            WalFrameKind::Samples,
            WAL_FLAG_COMPACT_FLOATS,
            rows_per_tablet as u32
        )
    );
    assert_eq!(
        (
            frames[3].2.kind,
            frames[3].2.flags,
            frames[3].2.ordinal_count
        ),
        (
            WalFrameKind::Samples,
            WAL_FLAG_COMPACT_FLOATS,
            rows_per_tablet as u32
        )
    );
    assert_eq!(
        frames
            .iter()
            .filter(|(_, _, h)| h.kind == WalFrameKind::CoalescedBatch)
            .count(),
        0
    );

    // Sudden power loss and full recovery verification.
    let cold = after_legacy.crash_image().recover();
    let recovered = open_with_wal_limit(cold, 1024 * 1024).unwrap();
    for (t, legacy_val) in [(1u64, 11.5f64), (2u64, 22.5f64)] {
        let fence = recovered.tablet_fence_state(TabletId(t)).unwrap();
        assert_eq!(fence.durable_seq, TabletSeq(3));
        assert_eq!(fence.committed_seq, TabletSeq(3));
        let view = recovered
            .open_read_view(TabletId(t), SCOPE, ReadWatermark::new(EPOCH, TabletSeq(3)))
            .unwrap();
        let first_rows = view
            .query_series_samples(series_id_for(t, 0), CoverageManifest::ALL_TIME)
            .unwrap();
        assert_eq!(first_rows.len(), 3);
        assert_eq!(first_rows[1].timestamp_ms, 2_000);
        assert_eq!(first_rows[1].value, SampleValue::Float(legacy_val));
        assert_eq!(first_rows[2].timestamp_ms, 3_000);
        assert_eq!(
            first_rows[2].value,
            SampleValue::Float((t * 1000) as f64 * 0.5)
        );
        for j in 1..rows_per_tablet {
            let rows = view
                .query_series_samples(series_id_for(t, j), CoverageManifest::ALL_TIME)
                .unwrap();
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[1].timestamp_ms, 3_000);
            assert_eq!(
                rows[1].value,
                SampleValue::Float((t * 1000 + j) as f64 * 0.5)
            );
        }
    }
}

/// Finds the exact byte offset of the second sub-record inside an encoded primary `CoalescedBatch`
/// frame (relative to the start of the frame).
fn primary_coalesced_second_subrecord_offset(frame: &[u8]) -> usize {
    let payload = &frame[hourwing_tablet_contract::TABLET_WAL_HEADER_LEN..];
    let mut r = hourwing_encoding::varint::Reader::new(payload);
    let _base_lsn = r.u64_le().unwrap();
    let subkind = r.u8().unwrap();
    assert_eq!(subkind, 1);
    let count = r.uvarint().unwrap();
    assert!(count >= 2);
    let _recorded_at = r.uvarint().unwrap();
    let _ts = r.varint().unwrap();
    let _start_ts = r.varint().unwrap();
    // Skip sub-record 0.
    let _tid = r.uvarint().unwrap();
    let _ep = r.uvarint().unwrap();
    let _seq = r.uvarint().unwrap();
    let _sb = r.bytes(16).unwrap();
    let _sha = r.bytes(32).unwrap();
    let n_samples = r.uvarint().unwrap() as usize;
    for _ in 0..n_samples {
        let _slot = r.bytes(2).unwrap();
        let _local = r.uvarint().unwrap();
        let _val = r.u64_le().unwrap();
    }
    hourwing_tablet_contract::TABLET_WAL_HEADER_LEN + r.pos()
}

#[test]
fn coalesced_super_frame_intra_frame_tear_and_bit_flip_recover_via_store_pool() {
    let rows_per_tablet = COMPACT_FLOAT_MIN_BATCH as u64;
    let build_base_disk = || {
        let fs = CrashFs::new();
        let mut pool = open_with_wal_limit(fs.clone(), 1024 * 1024).unwrap();
        register_tablets_with_role(&mut pool, 2, TabletRole::Primary);
        assert!(pool
            .submit_node_write_batch(primary_define_batch(
                &[1, 2],
                rows_per_tablet,
                SCOPE,
                1_000,
                10,
            ))
            .results
            .iter()
            .all(Result::is_ok));
        pool.advance_committed_seq(TabletId(1), EPOCH, TabletSeq(1))
            .unwrap();
        pool.advance_committed_seq(TabletId(2), EPOCH, TabletSeq(1))
            .unwrap();
        drop(pool);

        // Append an explicit early-dev CoalescedBatch (kind 6) super-frame for seq 2.
        let next_lsn = next_wal_lsn(&fs, 1);
        let entries: Vec<LegacyCoalescedPrimarySub> = [1u64, 2]
            .into_iter()
            .map(|t| LegacyCoalescedPrimarySub {
                tablet_id: TabletId(t),
                epoch: EPOCH,
                tablet_seq: TabletSeq(2),
                sub_batch_id: SubBatchId(200 + u128::from(t)),
                payload_sha256: [(t as u8).wrapping_add(200); 32],
                rows: (0..rows_per_tablet)
                    .map(|j| (series_id_for(t, j), (t * 1000 + j) as f64))
                    .collect(),
            })
            .collect();
        let frame =
            encode_legacy_coalesced_primary_frame(next_lsn, SCOPE, 1_000, 2_000, 0, &entries);
        append_raw_wal_frame(&fs, 1, &frame);
        fs
    };

    let template_fs = build_base_disk();
    let raw = read_raw_wal(&template_fs, 1);
    let frames = list_raw_frames(&raw);
    let (super_start, super_end, hdr) = *frames
        .iter()
        .find(|(_, _, h)| h.kind == WalFrameKind::CoalescedBatch)
        .expect("expected CoalescedBatch super-frame");
    assert_eq!(super_end, raw.len());
    assert_eq!(hdr.ordinal_count, (2 * rows_per_tablet) as u32);
    let sub1_rel = primary_coalesced_second_subrecord_offset(&raw[super_start..super_end]);

    let corruption_points = [
        ("frame_header", super_start + 20),
        (
            "common_header",
            super_start + hourwing_tablet_contract::TABLET_WAL_HEADER_LEN + 4,
        ),
        ("sub_record_boundary", super_start + sub1_rel),
        ("last_byte", super_end - 1),
    ];

    // Part A: Active-tail truncation and single-bit flip at every boundary must roll back
    // the entire super-frame atomically through PersistentTabletPool::open (zero partial tablet apply).
    for (label, offset) in corruption_points {
        for bit_flip in [false, true] {
            let fs = build_base_disk();
            let file = fs.open(&wal(1), Open::RW).unwrap();
            if bit_flip {
                let mut byte = [0u8; 1];
                hourwing_faultfs::read_exact_at(&file, &mut byte, offset as u64).unwrap();
                byte[0] ^= 0x01;
                write_all_at(&file, &byte, offset as u64).unwrap();
            } else {
                file.set_len(offset as u64).unwrap();
            }
            file.sync_all().unwrap();
            drop(file);

            let cold = fs.crash_image().recover();
            let recovered = open_with_wal_limit(cold.clone(), 1024 * 1024)
                .unwrap_or_else(|e| panic!("{label} bit_flip={bit_flip}: {e:?}"));
            assert_eq!(
                cold.metadata(&wal(1)).unwrap().len,
                super_start as u64,
                "{label} bit_flip={bit_flip} must truncate tail back to super_start"
            );
            for t in [1u64, 2] {
                let fence = recovered.tablet_fence_state(TabletId(t)).unwrap();
                assert_eq!(
                    fence.durable_seq,
                    TabletSeq(1),
                    "{label} bit_flip={bit_flip} tablet {t} must not partially apply seq 2"
                );
                assert_eq!(fence.committed_seq, TabletSeq(1));
                let view = recovered
                    .open_read_view(TabletId(t), SCOPE, ReadWatermark::new(EPOCH, TabletSeq(1)))
                    .unwrap();
                let rows = view
                    .query_series_samples(series_id_for(t, 0), CoverageManifest::ALL_TIME)
                    .unwrap();
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].timestamp_ms, 1_000);
            }
        }
    }

    // Part B: Closed-segment single-bit flip in a rotated super-frame must fail closed (CorruptFormat).
    for (label, offset) in corruption_points {
        let fs = build_base_disk();
        // Reopen with a tight segment cap so a follow-up batch rotates wal-1 into closed_segments.
        let mut pool = open_with_wal_limit(fs.clone(), 4096).unwrap();
        assert!(pool
            .submit_node_write_batch(primary_steady_batch(
                &[1, 2],
                rows_per_tablet,
                SCOPE,
                EPOCH,
                3_000,
                300,
                1.0,
            ))
            .results
            .iter()
            .all(Result::is_ok));
        assert_eq!(pool.active_wal_segment_seq(), 2);
        drop(pool);

        let file = fs.open(&wal(1), Open::RW).unwrap();
        let mut byte = [0u8; 1];
        hourwing_faultfs::read_exact_at(&file, &mut byte, offset as u64).unwrap();
        byte[0] ^= 0x01;
        write_all_at(&file, &byte, offset as u64).unwrap();
        file.sync_all().unwrap();
        drop(file);

        let cold = fs.crash_image().recover();
        assert!(
            matches!(
                open_with_wal_limit(cold, 4096),
                Err(ContractError::CorruptFormat(_))
            ),
            "closed-segment bit flip at {label} must fail closed"
        );
    }
}

#[test]
fn multi_tablet_compact_batch_fsync_failure_restart_retry_and_power_loss() {
    let rows_per_tablet = COMPACT_FLOAT_MIN_BATCH as u64;
    let tablet_count = 4u64;
    let tablets = [1u64, 2, 3, 4];

    // Primary super-frame fsync failure -> process restart -> retry -> power loss.
    {
        let fs = CrashFs::new();
        {
            let mut pool = open_with_wal_limit(fs.clone(), 1024 * 1024).unwrap();
            register_tablets_with_role(&mut pool, tablet_count, TabletRole::Primary);
            assert!(pool
                .submit_node_write_batch(primary_define_batch(
                    &tablets,
                    rows_per_tablet,
                    SCOPE,
                    1_000,
                    10,
                ))
                .results
                .iter()
                .all(Result::is_ok));
            for t in tablets {
                pool.advance_committed_seq(TabletId(t), EPOCH, TabletSeq(1))
                    .unwrap();
            }
        }

        let seq2_batch =
            primary_steady_batch(&tablets, rows_per_tablet, SCOPE, EPOCH, 2_000, 200, 0.25);
        let faulty = fail_sync(&fs, Op::SyncData, wal(1));
        let mut pool = open_with_wal_limit(faulty.clone(), 1024 * 1024).unwrap();
        let failed = pool.submit_node_write_batch(seq2_batch.clone());
        assert_eq!(failed.results.len(), 4);
        assert!(failed
            .results
            .iter()
            .all(|r| matches!(r, Err(ContractError::StorageIo(_)))));
        assert_eq!(faulty.faults().len(), 1);
        assert!(pool.is_poisoned());
        for t in tablets {
            assert_eq!(
                pool.tablet_fence_state(TabletId(t)).unwrap().durable_seq,
                TabletSeq(1)
            );
        }
        drop(pool);

        // Process restart sees the complete super-frame in page cache; immediate power loss does not.
        let restarted = fs.process_restart();
        let SegmentScanOutcome::Valid {
            records: cached_recs,
            had_torn_tail: false,
            ..
        } = scan_wal_segment(&restarted, &wal(1)).unwrap()
        else {
            panic!("expected valid cached WAL segment");
        };
        let SegmentScanOutcome::Valid {
            records: durable_recs,
            had_torn_tail: false,
            ..
        } = scan_wal_segment(&fs.crash_image().recover(), &wal(1)).unwrap()
        else {
            panic!("expected valid durable WAL segment");
        };
        assert_eq!(cached_recs.len(), durable_recs.len() + 4);

        // Reopen on restarted host (stabilizes the super-frame), retry exact batch, commit, power loss.
        let mut recovered = open_with_wal_limit(restarted.clone(), 1024 * 1024).unwrap();
        for t in tablets {
            assert_eq!(
                recovered
                    .tablet_fence_state(TabletId(t))
                    .unwrap()
                    .durable_seq,
                TabletSeq(2)
            );
        }
        restarted.start_recording(128).unwrap();
        let retry_out = recovered.submit_node_write_batch(seq2_batch);
        assert_eq!(retry_out.wal_sync_ops, 0);
        for res in retry_out.results {
            let ack = res.unwrap();
            assert!(ack.deduplicated_from_ledger);
            assert_eq!(ack.receipt.tablet_seq, TabletSeq(2));
        }
        assert!(!restarted
            .steps()
            .iter()
            .any(|s| matches!(s.op, Op::WriteAt | Op::SyncData | Op::SyncAll | Op::SyncDir)));
        for t in tablets {
            recovered
                .advance_committed_seq(TabletId(t), EPOCH, TabletSeq(2))
                .unwrap();
        }
        drop(recovered);

        let cold = restarted.crash_image().recover();
        let after_power_loss = open_with_wal_limit(cold, 1024 * 1024).unwrap();
        for t in tablets {
            let fence = after_power_loss.tablet_fence_state(TabletId(t)).unwrap();
            assert_eq!(fence.durable_seq, TabletSeq(2));
            assert_eq!(fence.committed_seq, TabletSeq(2));
            let view = after_power_loss
                .open_read_view(TabletId(t), SCOPE, ReadWatermark::new(EPOCH, TabletSeq(2)))
                .unwrap();
            for j in 0..rows_per_tablet {
                let rows = view
                    .query_series_samples(series_id_for(t, j), CoverageManifest::ALL_TIME)
                    .unwrap();
                assert_eq!(rows.len(), 2);
                assert_eq!(
                    rows[1].value,
                    SampleValue::Float((t * 1000 + j) as f64 * 0.25)
                );
            }
        }
    }

    // Secondary super-frame fsync failure -> process restart -> retry -> power loss.
    {
        let fs = CrashFs::new();
        {
            let mut pool = open_with_wal_limit(fs.clone(), 1024 * 1024).unwrap();
            register_tablets_with_role(&mut pool, tablet_count, TabletRole::Secondary);
            let seq1 = NodeReplicateBatch {
                frames: tablets
                    .iter()
                    .map(|&t| {
                        let origin = OriginSeq::new(EPOCH, TabletSeq(1), 0);
                        let mut defs = Vec::new();
                        let mut samples = Vec::new();
                        for j in 0..rows_per_tablet {
                            let sid = series_id_for(t, j);
                            defs.push(
                                SeriesDef::new(
                                    SCOPE,
                                    sid,
                                    vec![
                                        CanonicalLabel::new("__name__", "sec_fsync").unwrap(),
                                        CanonicalLabel::new("j", j.to_string()).unwrap(),
                                        CanonicalLabel::new("t", t.to_string()).unwrap(),
                                    ],
                                    origin,
                                )
                                .unwrap(),
                            );
                            samples.push(TimedSample {
                                series_id: sid,
                                timestamp_ms: 1_000,
                                start_timestamp_ms: 0,
                                value: SampleValue::Float(j as f64),
                                origin,
                            });
                        }
                        TabletReplicateFrame {
                            tablet_id: TabletId(t),
                            epoch: EPOCH,
                            tablet_seq: TabletSeq(1),
                            scope_id: SCOPE,
                            sub_batch_id: SubBatchId(u128::from(t)),
                            payload_sha256: [t as u8; 32],
                            piggybacked_committed_seq: TabletSeq(1),
                            inline_series_defs: defs,
                            samples,
                            exemplars: Vec::new(),
                        }
                    })
                    .collect(),
            };
            assert!(pool
                .apply_node_replicate_batch(seq1)
                .results
                .iter()
                .all(Result::is_ok));
        }

        let seq2 = NodeReplicateBatch {
            frames: tablets
                .iter()
                .map(|&t| {
                    let origin = OriginSeq::new(EPOCH, TabletSeq(2), 0);
                    let samples = (0..rows_per_tablet)
                        .map(|j| TimedSample {
                            series_id: series_id_for(t, j),
                            timestamp_ms: 2_000,
                            start_timestamp_ms: 0,
                            value: SampleValue::Float((t * 500 + j) as f64),
                            origin,
                        })
                        .collect();
                    TabletReplicateFrame {
                        tablet_id: TabletId(t),
                        epoch: EPOCH,
                        tablet_seq: TabletSeq(2),
                        scope_id: SCOPE,
                        sub_batch_id: SubBatchId(2_000 + u128::from(t)),
                        payload_sha256: [(t + 30) as u8; 32],
                        piggybacked_committed_seq: TabletSeq(2),
                        inline_series_defs: Vec::new(),
                        samples,
                        exemplars: Vec::new(),
                    }
                })
                .collect(),
        };

        let faulty = fail_sync(&fs, Op::SyncData, wal(1));
        let mut pool = open_with_wal_limit(faulty.clone(), 1024 * 1024).unwrap();
        let failed = pool.apply_node_replicate_batch(seq2.clone());
        assert!(failed
            .results
            .iter()
            .all(|r| matches!(r, Err(ContractError::StorageIo(_)))));
        assert_eq!(faulty.faults().len(), 1);
        assert!(pool.is_poisoned());
        drop(pool);

        let restarted = fs.process_restart();
        let mut recovered = open_with_wal_limit(restarted.clone(), 1024 * 1024).unwrap();
        restarted.start_recording(128).unwrap();
        let retry_out = recovered.apply_node_replicate_batch(seq2);
        assert_eq!(retry_out.wal_sync_ops, 0);
        for res in retry_out.results {
            let ack = res.unwrap();
            assert_eq!(ack.durable_seq, TabletSeq(2));
            assert_eq!(ack.visible_committed_seq, TabletSeq(2));
        }
        assert!(!restarted
            .steps()
            .iter()
            .any(|s| matches!(s.op, Op::WriteAt | Op::SyncData | Op::SyncAll | Op::SyncDir)));
        drop(recovered);

        let cold = restarted.crash_image().recover();
        let after_power_loss = open_with_wal_limit(cold, 1024 * 1024).unwrap();
        for t in tablets {
            let fence = after_power_loss.tablet_fence_state(TabletId(t)).unwrap();
            assert_eq!(fence.durable_seq, TabletSeq(2));
            assert_eq!(fence.committed_seq, TabletSeq(2));
            let view = after_power_loss
                .open_read_view(TabletId(t), SCOPE, ReadWatermark::new(EPOCH, TabletSeq(2)))
                .unwrap();
            let rows = view
                .query_series_samples(series_id_for(t, 0), CoverageManifest::ALL_TIME)
                .unwrap();
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[1].value, SampleValue::Float((t * 500) as f64));
        }
    }
}

#[test]
fn coalesced_super_frame_segment_retained_when_only_first_tablet_checkpointed() {
    let fs = CrashFs::new();
    let rows_per_tablet = COMPACT_FLOAT_MIN_BATCH as u64;
    let tablets = [1u64, 2, 3, 4];

    // Seq 1: define series on all 4 tablets, commit, checkpoint -> rotates cleanly to wal-2.
    {
        let mut pool = open_with_wal_limit(fs.clone(), 1024 * 1024).unwrap();
        register_tablets_with_role(&mut pool, 4, TabletRole::Primary);
        assert!(pool
            .submit_node_write_batch(primary_define_batch(
                &tablets,
                rows_per_tablet,
                SCOPE,
                1_000,
                10,
            ))
            .results
            .iter()
            .all(Result::is_ok));
        for t in tablets {
            pool.advance_committed_seq(TabletId(t), EPOCH, TabletSeq(1))
                .unwrap();
        }
        pool.sim_step_checkpoint_l0().unwrap();
        assert_eq!(pool.active_wal_segment_seq(), 2);
    }

    // Append an explicit early-dev kind-6 CoalescedBatch super-frame for seq 2 across all 4
    // tablets into wal-2 (whose outer TabletWalHeader carries TabletId(1)).
    {
        let next_lsn = next_wal_lsn(&fs, 2);
        let entries: Vec<LegacyCoalescedPrimarySub> = tablets
            .iter()
            .map(|&t| LegacyCoalescedPrimarySub {
                tablet_id: TabletId(t),
                epoch: EPOCH,
                tablet_seq: TabletSeq(2),
                sub_batch_id: SubBatchId(200 + u128::from(t)),
                payload_sha256: [(t as u8).wrapping_add(200); 32],
                rows: (0..rows_per_tablet)
                    .map(|j| (series_id_for(t, j), (t * 1000 + j) as f64 * 0.5))
                    .collect(),
            })
            .collect();
        let frame =
            encode_legacy_coalesced_primary_frame(next_lsn, SCOPE, 1_000, 2_000, 0, &entries);
        append_raw_wal_frame(&fs, 2, &frame);
    }

    // Reopen with a tight WAL segment limit so opening replays the legacy kind-6 frame in wal-2
    // and appending new regular writes forces segment rotation.
    let shared = parking_lot::Mutex::new(open_with_wal_limit(fs.clone(), 4096).unwrap());
    {
        let mut pool = shared.lock();
        assert_eq!(pool.active_wal_segment_seq(), 2);
        for t in tablets {
            assert_eq!(
                pool.tablet_fence_state(TabletId(t)).unwrap().durable_seq,
                TabletSeq(2)
            );
            assert_eq!(
                pool.tablet_fence_state(TabletId(t)).unwrap().committed_seq,
                TabletSeq(1)
            );
        }
        let raw_wal2 = read_raw_wal(&fs, 2);
        let frames_wal2 = list_raw_frames(&raw_wal2);
        assert_eq!(frames_wal2.len(), 1);
        assert_eq!(frames_wal2[0].2.kind, WalFrameKind::CoalescedBatch);
        assert_eq!(frames_wal2[0].2.tablet_id, TabletId(1));

        // Drive rotation of wal-2 into closed_segments using follow-up writes on TabletId(1) only,
        // and commit ONLY TabletId(1) so Tablets 2..=4 stay uncommitted/uncheckpointed at seq 1.
        let mut sb = 300u128;
        let mut ts = 3_000i64;
        while pool.active_wal_segment_seq() == 2 {
            assert!(pool
                .submit_node_write_batch(primary_steady_batch(
                    &[1],
                    rows_per_tablet,
                    SCOPE,
                    EPOCH,
                    ts,
                    sb,
                    0.5,
                ))
                .results
                .iter()
                .all(Result::is_ok));
            sb += 10;
            ts += 1_000;
        }
        let active_seq = pool.active_wal_segment_seq();
        assert!(active_seq >= 3);
        assert_eq!(
            list_raw_frames(&read_raw_wal(&fs, active_seq))
                .iter()
                .filter(|(_, _, h)| h.kind == WalFrameKind::CoalescedBatch)
                .count(),
            0,
            "new writes appended after opening legacy kind-6 WAL must never emit kind 6"
        );
        let t1_durable = pool.tablet_fence_state(TabletId(1)).unwrap().durable_seq;
        pool.advance_committed_seq(TabletId(1), EPOCH, t1_durable)
            .unwrap();
    }

    // OnlineMaintenance checkpoints ONLY committed TabletId(1) and publishes a new manifest.
    let mut maint = OnlineMaintenance::default();
    let step = maint.step(&shared).unwrap();
    assert!(step.manifest_published);

    {
        let pool = shared.lock();
        let t1_cut = pool
            .tablet_fence_state(TabletId(1))
            .unwrap()
            .checkpoint_cut_seq;
        assert!(
            t1_cut >= TabletSeq(2),
            "tablet 1 must be checkpointed past seq 2, got {t1_cut:?}"
        );
        for t in [2u64, 3, 4] {
            assert_eq!(
                pool.tablet_fence_state(TabletId(t))
                    .unwrap()
                    .checkpoint_cut_seq,
                TabletSeq(1),
                "tablet {t} must remain uncheckpointed at seq 1"
            );
        }
        assert!(pool.active_wal_segment_seq() >= 3);
        assert!(
            fs.metadata(&wal(2)).is_ok(),
            "wal-2 containing uncheckpointed tablets 2..=4 in the super-frame MUST be retained"
        );
        let closed_wal2 = pool
            .closed_wal_segments()
            .iter()
            .find(|s| s.span.segment_seq == 2)
            .expect("wal-2 must remain tracked in closed_wal_segments");
        assert!(
            closed_wal2
                .span
                .per_tablet_max_seq
                .get(&TabletId(1))
                .is_some_and(|&seq| seq >= TabletSeq(2)),
            "wal-2 span must cover tablet 1 at or past seq 2"
        );
        for t in [2u64, 3, 4] {
            assert_eq!(
                closed_wal2.span.per_tablet_max_seq.get(&TabletId(t)),
                Some(&TabletSeq(2)),
                "wal-2 span must record tablet {t} seq 2 from CoalescedBatch"
            );
        }
    }
    drop(shared);

    // Power loss must preserve all uncheckpointed tablets from wal-2.
    // Run OnlineMaintenance AFTER cold recovery and BEFORE committing tablets 2..=4
    // (with a fresh committed write on tablet 1 to force manifest publication) to verify
    // the recovery-reconstructed closed-segment span still retains wal-2 for tablets 2..=4.
    let cold = fs.crash_image().recover();
    let recovered_shared =
        parking_lot::Mutex::new(open_with_wal_limit(cold.clone(), 4096).unwrap());
    assert!(cold.metadata(&wal(2)).is_ok());
    {
        let mut recovered = recovered_shared.lock();
        assert!(recovered
            .submit_node_write_batch(primary_steady_batch(
                &[1],
                rows_per_tablet,
                SCOPE,
                EPOCH,
                9_000,
                900,
                0.5,
            ))
            .results
            .iter()
            .all(Result::is_ok));
        let t1_durable = recovered
            .tablet_fence_state(TabletId(1))
            .unwrap()
            .durable_seq;
        recovered
            .advance_committed_seq(TabletId(1), EPOCH, t1_durable)
            .unwrap();
    }
    let mut post_recovery_maint = OnlineMaintenance::default();
    let pre_commit_step = post_recovery_maint.step(&recovered_shared).unwrap();
    assert!(pre_commit_step.manifest_published);
    assert!(
        cold.metadata(&wal(2)).is_ok(),
        "wal-2 MUST stay retained when maintenance runs after cold recovery before tablets 2..=4 commit"
    );
    {
        let mut recovered = recovered_shared.lock();
        let closed_wal2 = recovered
            .closed_wal_segments()
            .iter()
            .find(|s| s.span.segment_seq == 2)
            .expect("wal-2 must remain tracked after post-recovery maintenance");
        for t in [2u64, 3, 4] {
            assert_eq!(
                closed_wal2.span.per_tablet_max_seq.get(&TabletId(t)),
                Some(&TabletSeq(2))
            );
            assert_eq!(
                recovered
                    .tablet_fence_state(TabletId(t))
                    .unwrap()
                    .checkpoint_cut_seq,
                TabletSeq(1)
            );
            assert_eq!(
                recovered
                    .tablet_fence_state(TabletId(t))
                    .unwrap()
                    .durable_seq,
                TabletSeq(2)
            );
        }
        for t in [2u64, 3, 4] {
            recovered
                .advance_committed_seq(TabletId(t), EPOCH, TabletSeq(2))
                .unwrap();
        }
        for t in tablets {
            let wm_seq = recovered
                .tablet_fence_state(TabletId(t))
                .unwrap()
                .committed_seq;
            let view = recovered
                .open_read_view(TabletId(t), SCOPE, ReadWatermark::new(EPOCH, wm_seq))
                .unwrap();
            for j in 0..rows_per_tablet {
                let rows = view
                    .query_series_samples(series_id_for(t, j), CoverageManifest::ALL_TIME)
                    .unwrap();
                assert!(rows.len() >= 2);
                assert_eq!(rows[1].timestamp_ms, 2_000);
                assert_eq!(
                    rows[1].value,
                    SampleValue::Float((t * 1000 + j) as f64 * 0.5)
                );
            }
        }
    }

    // Once tablets 2..=4 are also committed and checkpointed, wal-2 is safely reclaimed.
    let mut maint2 = OnlineMaintenance::default();
    let step2 = maint2.step(&recovered_shared).unwrap();
    assert!(step2.manifest_published);
    let recovered = recovered_shared.lock();
    for t in [2u64, 3, 4] {
        assert_eq!(
            recovered
                .tablet_fence_state(TabletId(t))
                .unwrap()
                .checkpoint_cut_seq,
            TabletSeq(2)
        );
    }
    assert!(
        cold.metadata(&wal(2)).is_err(),
        "wal-2 should be reclaimed once all tablets in the super-frame are checkpointed"
    );
    assert!(recovered
        .closed_wal_segments()
        .iter()
        .all(|s| s.span.segment_seq != 2));
}

#[test]
fn multi_tablet_compact_float_boundaries_never_emit_coalesced_kind6_end_to_end() {
    let fs = CrashFs::new();
    let rows_64 = COMPACT_FLOAT_MIN_BATCH as u64;
    let rows_63 = rows_64 - 1;
    let scope_b = ScopeId(3);

    let mut pool = open_with_wal_limit(fs.clone(), 4 * 1024 * 1024).unwrap();
    register_tablets_with_role(&mut pool, 5, TabletRole::Primary);

    // Define 64 series on ScopeId(2) for T1..=T5, and also 64 series on ScopeId(3) for T3..=T4.
    assert!(pool
        .submit_node_write_batch(primary_define_batch(
            &[1, 2, 3, 4, 5],
            rows_64,
            SCOPE,
            1_000,
            10,
        ))
        .results
        .iter()
        .all(Result::is_ok));
    let scope_b_defs = NodeWriteBatch {
        sub_batches: [3u64, 4]
            .into_iter()
            .map(|t| {
                let mut defs = Vec::new();
                let mut samples = Vec::new();
                for j in 0..rows_64 {
                    let slot = SlotId(((t - 1) * 16 + (j / 4)) as u16);
                    let sid = SeriesId::encode(slot, 100 + (j % 4) + 1).unwrap();
                    defs.push(
                        SeriesDef::new(
                            scope_b,
                            sid,
                            vec![
                                CanonicalLabel::new("__name__", "w2b_scope_b").unwrap(),
                                CanonicalLabel::new("j", j.to_string()).unwrap(),
                                CanonicalLabel::new("t", t.to_string()).unwrap(),
                            ],
                            OriginSeq::ZERO,
                        )
                        .unwrap(),
                    );
                    samples.push((sid, 1_000, SampleValue::Float(j as f64)));
                }
                TabletWriteSubBatch {
                    tablet_id: TabletId(t),
                    epoch: EPOCH,
                    scope_id: scope_b,
                    sub_batch_id: SubBatchId(50 + u128::from(t)),
                    payload_sha256: [(t + 50) as u8; 32],
                    series_defs: defs,
                    samples,
                    exemplars: Vec::new(),
                }
            })
            .collect(),
    };
    assert!(pool
        .submit_node_write_batch(scope_b_defs)
        .results
        .iter()
        .all(Result::is_ok));

    let count_frames_since = |fs: &CrashFs, prev_count: usize| -> Vec<(WalFrameKind, u8, u32)> {
        let raw = read_raw_wal(fs, 1);
        list_raw_frames(&raw)[prev_count..]
            .iter()
            .map(|(_, _, h)| (h.kind, h.flags, h.ordinal_count))
            .collect()
    };
    let mut seen = list_raw_frames(&read_raw_wal(&fs, 1)).len();

    // 1. 63-row threshold: below MIN_FLOAT_BATCH (64) -> full-row Samples frames, no super-frame.
    assert!(pool
        .submit_node_write_batch(primary_steady_batch(
            &[1, 2],
            rows_63,
            SCOPE,
            EPOCH,
            2_000,
            200,
            1.0,
        ))
        .results
        .iter()
        .all(Result::is_ok));
    let new_63 = count_frames_since(&fs, seen);
    assert_eq!(
        new_63,
        vec![
            (WalFrameKind::Samples, 0, rows_63 as u32),
            (WalFrameKind::Samples, 0, rows_63 as u32),
        ]
    );
    seen += new_63.len();

    // 2. 64-row threshold: hits MIN_FLOAT_BATCH -> 2 single-tablet compact Samples frames (0 kind 6).
    assert!(pool
        .submit_node_write_batch(primary_steady_batch(
            &[1, 2],
            rows_64,
            SCOPE,
            EPOCH,
            3_000,
            300,
            1.0,
        ))
        .results
        .iter()
        .all(Result::is_ok));
    let new_64 = count_frames_since(&fs, seen);
    assert_eq!(
        new_64,
        vec![
            (
                WalFrameKind::Samples,
                WAL_FLAG_COMPACT_FLOATS,
                rows_64 as u32
            ),
            (
                WalFrameKind::Samples,
                WAL_FLAG_COMPACT_FLOATS,
                rows_64 as u32
            ),
        ]
    );
    seen += new_64.len();

    // 3. Different scopes in one batch (T1,T2 on SCOPE; T3,T4 on scope_b) -> 4 compact Samples frames.
    let mut diff_scope_subs =
        primary_steady_batch(&[1, 2], rows_64, SCOPE, EPOCH, 4_000, 400, 1.0).sub_batches;
    for t in [3u64, 4] {
        let samples = (0..rows_64)
            .map(|j| {
                let slot = SlotId(((t - 1) * 16 + (j / 4)) as u16);
                let sid = SeriesId::encode(slot, 100 + (j % 4) + 1).unwrap();
                (sid, 4_000, SampleValue::Float((t * 10 + j) as f64))
            })
            .collect();
        diff_scope_subs.push(TabletWriteSubBatch {
            tablet_id: TabletId(t),
            epoch: EPOCH,
            scope_id: scope_b,
            sub_batch_id: SubBatchId(400 + u128::from(t)),
            payload_sha256: [(t + 80) as u8; 32],
            series_defs: Vec::new(),
            samples,
            exemplars: Vec::new(),
        });
    }
    assert!(pool
        .submit_node_write_batch(NodeWriteBatch {
            sub_batches: diff_scope_subs,
        })
        .results
        .iter()
        .all(Result::is_ok));
    let new_scope = count_frames_since(&fs, seen);
    assert_eq!(
        new_scope,
        vec![
            (
                WalFrameKind::Samples,
                WAL_FLAG_COMPACT_FLOATS,
                rows_64 as u32
            );
            4
        ]
    );
    seen += new_scope.len();

    // 4. Different timestamps in one batch (T1,T2 @ 5_000; T3,T4 @ 6_000) -> 4 compact Samples frames.
    let mut diff_ts_subs =
        primary_steady_batch(&[1, 2], rows_64, SCOPE, EPOCH, 5_000, 500, 1.0).sub_batches;
    diff_ts_subs
        .extend(primary_steady_batch(&[3, 4], rows_64, SCOPE, EPOCH, 6_000, 510, 1.0).sub_batches);
    assert!(pool
        .submit_node_write_batch(NodeWriteBatch {
            sub_batches: diff_ts_subs,
        })
        .results
        .iter()
        .all(Result::is_ok));
    let new_ts = count_frames_since(&fs, seen);
    assert_eq!(
        new_ts,
        vec![
            (
                WalFrameKind::Samples,
                WAL_FLAG_COMPACT_FLOATS,
                rows_64 as u32
            );
            4
        ]
    );
    seen += new_ts.len();

    // 5. New series inserted in the middle (T1,T2 steady; T3 introduces a brand-new series; T4,T5 steady)
    //    -> 2 compact Samples + 1 SamplesWithDefs + 2 compact Samples (0 CoalescedBatch).
    let mut mid_new_subs =
        primary_steady_batch(&[1, 2], rows_64, SCOPE, EPOCH, 7_000, 700, 1.0).sub_batches;
    let new_sid = SeriesId::encode(SlotId(32), 999).unwrap();
    let new_def = SeriesDef::new(
        SCOPE,
        new_sid,
        vec![CanonicalLabel::new("__name__", "mid_new_series").unwrap()],
        OriginSeq::ZERO,
    )
    .unwrap();
    let mut t3_samples: Vec<_> = (0..rows_64)
        .map(|j| (series_id_for(3, j), 7_000, SampleValue::Float(j as f64)))
        .collect();
    t3_samples.push((new_sid, 7_000, SampleValue::Float(999.5)));
    mid_new_subs.push(TabletWriteSubBatch {
        tablet_id: TabletId(3),
        epoch: EPOCH,
        scope_id: SCOPE,
        sub_batch_id: SubBatchId(703),
        payload_sha256: [0x73; 32],
        series_defs: vec![new_def],
        samples: t3_samples,
        exemplars: Vec::new(),
    });
    mid_new_subs
        .extend(primary_steady_batch(&[4, 5], rows_64, SCOPE, EPOCH, 7_000, 700, 1.0).sub_batches);
    assert!(pool
        .submit_node_write_batch(NodeWriteBatch {
            sub_batches: mid_new_subs,
        })
        .results
        .iter()
        .all(Result::is_ok));
    let new_mid = count_frames_since(&fs, seen);
    assert_eq!(
        new_mid,
        vec![
            (
                WalFrameKind::Samples,
                WAL_FLAG_COMPACT_FLOATS,
                rows_64 as u32
            ),
            (
                WalFrameKind::Samples,
                WAL_FLAG_COMPACT_FLOATS,
                rows_64 as u32
            ),
            (
                WalFrameKind::SamplesWithDefs,
                hourwing_tablet_contract::WAL_FLAG_HAS_INLINE_SERIES_DEFS,
                (rows_64 + 1) as u32,
            ),
            (
                WalFrameKind::Samples,
                WAL_FLAG_COMPACT_FLOATS,
                rows_64 as u32
            ),
            (
                WalFrameKind::Samples,
                WAL_FLAG_COMPACT_FLOATS,
                rows_64 as u32
            ),
        ]
    );
    assert_eq!(
        list_raw_frames(&read_raw_wal(&fs, 1))
            .iter()
            .filter(|(_, _, h)| h.kind == WalFrameKind::CoalescedBatch)
            .count(),
        0,
        "entire WAL must contain 0 CoalescedBatch frames under normal writes"
    );

    for t in 1..=5u64 {
        let durable = pool.tablet_fence_state(TabletId(t)).unwrap().durable_seq;
        pool.advance_committed_seq(TabletId(t), EPOCH, durable)
            .unwrap();
    }
    drop(pool);

    // Cold recovery verifies every split batch and the mid-inserted new series.
    let recovered = open_with_wal_limit(fs.crash_image().recover(), 4 * 1024 * 1024).unwrap();
    let t3_seq = recovered
        .tablet_fence_state(TabletId(3))
        .unwrap()
        .committed_seq;
    let view = recovered
        .open_read_view(TabletId(3), SCOPE, ReadWatermark::new(EPOCH, t3_seq))
        .unwrap();
    let new_rows = view
        .query_series_samples(new_sid, CoverageManifest::ALL_TIME)
        .unwrap();
    assert_eq!(new_rows.len(), 1);
    assert_eq!(new_rows[0].value, SampleValue::Float(999.5));
}

#[test]
fn coalesced_secondary_older_origin_epoch_and_primary_pending_prefix() {
    let rows_per_tablet = COMPACT_FLOAT_MIN_BATCH as u64;

    // Part A: Secondary tablets at Epoch(3) receiving coalesced float replication carrying older
    // origin_epochs (Epoch(1) and Epoch(2)) survive crash recovery with exact per-tablet origins.
    {
        let fs = CrashFs::new();
        let mut pool = open_with_wal_limit(fs.clone(), 1024 * 1024).unwrap();
        register_tablets_with_role(&mut pool, 2, TabletRole::Secondary);

        let seq1 = NodeReplicateBatch {
            frames: [1u64, 2]
                .into_iter()
                .map(|t| {
                    let origin = OriginSeq::new(Epoch(1), TabletSeq(1), 0);
                    let mut defs = Vec::new();
                    let mut samples = Vec::new();
                    for j in 0..rows_per_tablet {
                        let sid = series_id_for(t, j);
                        defs.push(
                            SeriesDef::new(
                                SCOPE,
                                sid,
                                vec![
                                    CanonicalLabel::new("__name__", "retag_sec").unwrap(),
                                    CanonicalLabel::new("j", j.to_string()).unwrap(),
                                    CanonicalLabel::new("t", t.to_string()).unwrap(),
                                ],
                                origin,
                            )
                            .unwrap(),
                        );
                        samples.push(TimedSample {
                            series_id: sid,
                            timestamp_ms: 1_000,
                            start_timestamp_ms: 0,
                            value: SampleValue::Float(j as f64),
                            origin,
                        });
                    }
                    TabletReplicateFrame {
                        tablet_id: TabletId(t),
                        epoch: Epoch(1),
                        tablet_seq: TabletSeq(1),
                        scope_id: SCOPE,
                        sub_batch_id: SubBatchId(u128::from(t)),
                        payload_sha256: [t as u8; 32],
                        piggybacked_committed_seq: TabletSeq(1),
                        inline_series_defs: defs,
                        samples,
                        exemplars: Vec::new(),
                    }
                })
                .collect(),
        };
        assert!(pool
            .apply_node_replicate_batch(seq1)
            .results
            .iter()
            .all(Result::is_ok));

        for t in [1u64, 2] {
            pool.advance_incumbent_epoch(TabletId(t), Epoch(3)).unwrap();
        }
        drop(pool);

        // Append an explicit legacy-dev CoalescedBatch secondary super-frame carrying older
        // origin_epochs (Epoch(1) and Epoch(2)) at incumbent Epoch(3).
        let next_lsn = next_wal_lsn(&fs, 1);
        let sec_entries: Vec<LegacyCoalescedSecondarySub> = [(1u64, Epoch(1)), (2u64, Epoch(2))]
            .into_iter()
            .map(|(t, orig_ep)| LegacyCoalescedSecondarySub {
                tablet_id: TabletId(t),
                epoch: Epoch(3),
                tablet_seq: TabletSeq(2),
                piggybacked_committed_seq: TabletSeq(2),
                origin_epoch: orig_ep,
                origin_seq: TabletSeq(2),
                sub_batch_id: SubBatchId(200 + u128::from(t)),
                payload_sha256: [(t + 20) as u8; 32],
                rows: (0..rows_per_tablet)
                    .map(|j| (series_id_for(t, j), (t * 100 + j) as f64 + 0.75))
                    .collect(),
            })
            .collect();
        let frame = encode_legacy_coalesced_secondary_frame(
            next_lsn,
            SCOPE,
            1_000,
            2_000,
            500,
            &sec_entries,
        );
        append_raw_wal_frame(&fs, 1, &frame);

        let frames = list_raw_frames(&read_raw_wal(&fs, 1));
        assert_eq!(
            frames
                .iter()
                .filter(|(_, _, h)| h.kind == WalFrameKind::CoalescedBatch)
                .count(),
            1
        );

        let recovered = open_with_wal_limit(fs.crash_image().recover(), 1024 * 1024).unwrap();
        for (t, orig_ep) in [(1u64, Epoch(1)), (2u64, Epoch(2))] {
            let fence = recovered.tablet_fence_state(TabletId(t)).unwrap();
            assert_eq!(fence.lineage.epoch_of(TabletSeq(2)), Some(orig_ep));
            let view = recovered
                .open_read_view(
                    TabletId(t),
                    SCOPE,
                    ReadWatermark::new(Epoch(3), TabletSeq(2)),
                )
                .unwrap();
            let rows = view
                .query_series_samples(series_id_for(t, 0), CoverageManifest::ALL_TIME)
                .unwrap();
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[1].origin, OriginSeq::new(orig_ep, TabletSeq(2), 0));
            assert_eq!(rows[1].start_timestamp_ms, 500);
            assert_eq!(rows[1].value, SampleValue::Float((t * 100) as f64 + 0.75));
        }
    }

    // Part B: Pending primary prefix read (`pending_primary_replication`) over CoalescedBatch
    // super-frames, including skipping a superseded older-epoch SecondaryReplicate super-frame
    // after rejoin + promotion and reading across an incumbent epoch change + cold crash recovery.
    {
        let fs_src = CrashFs::new();
        let fs_rep = CrashFs::new();
        let mut src = open_with_wal_limit(fs_src.clone(), 1024 * 1024).unwrap();
        let mut rep = open_with_wal_limit(fs_rep.clone(), 1024 * 1024).unwrap();
        register_tablets_with_role(&mut src, 2, TabletRole::Primary);
        register_tablets_with_role(&mut rep, 2, TabletRole::Secondary);

        // Seq 1: define 64 series per tablet, replicate to secondary, commit seq 1.
        assert!(src
            .submit_node_write_batch(primary_define_batch(
                &[1, 2],
                rows_per_tablet,
                SCOPE,
                1_000,
                10,
            ))
            .results
            .iter()
            .all(Result::is_ok));
        let mut seq1_frames = Vec::new();
        for t in [1u64, 2] {
            seq1_frames.extend(src.pending_primary_replication(TabletId(t), EPOCH).unwrap());
            src.advance_committed_seq(TabletId(t), EPOCH, TabletSeq(1))
                .unwrap();
        }
        assert!(rep
            .apply_node_replicate_batch(NodeReplicateBatch {
                frames: seq1_frames,
            })
            .results
            .iter()
            .all(Result::is_ok));

        let enrollments: Vec<_> = [1u64, 2]
            .into_iter()
            .map(|t| src.export_enrollment(TabletId(t), EPOCH).unwrap())
            .collect();

        // Seq 2 on source: append an explicit legacy-dev CoalescedBatch primary super-frame
        // (uncommitted) and reopen to verify pending_primary_replication decodes kind 6 cleanly.
        drop(src);
        let src_lsn = next_wal_lsn(&fs_src, 1);
        let src_entries: Vec<LegacyCoalescedPrimarySub> = [1u64, 2]
            .into_iter()
            .map(|t| LegacyCoalescedPrimarySub {
                tablet_id: TabletId(t),
                epoch: EPOCH,
                tablet_seq: TabletSeq(2),
                sub_batch_id: SubBatchId(200 + u128::from(t)),
                payload_sha256: [(t as u8).wrapping_add(200); 32],
                rows: (0..rows_per_tablet)
                    .map(|j| (series_id_for(t, j), (t * 1000 + j) as f64))
                    .collect(),
            })
            .collect();
        let src_super =
            encode_legacy_coalesced_primary_frame(src_lsn, SCOPE, 1_000, 2_000, 0, &src_entries);
        append_raw_wal_frame(&fs_src, 1, &src_super);
        let src = open_with_wal_limit(fs_src.clone(), 1024 * 1024).unwrap();
        for t in [1u64, 2] {
            let pending = src.pending_primary_replication(TabletId(t), EPOCH).unwrap();
            assert_eq!(pending.len(), 1);
            assert_eq!(pending[0].tablet_seq, TabletSeq(2));
            assert_eq!(pending[0].samples.len(), rows_per_tablet as usize);
            assert_eq!(
                pending[0].inline_series_defs.len(),
                rows_per_tablet as usize
            );
        }

        // Append an explicit legacy-dev CoalescedBatch secondary super-frame on `rep` for
        // uncommitted seq 2 (piggybacked_committed_seq = 1) and reopen `rep`.
        drop(rep);
        let rep_lsn = next_wal_lsn(&fs_rep, 1);
        let rep_entries: Vec<LegacyCoalescedSecondarySub> = [1u64, 2]
            .into_iter()
            .map(|t| LegacyCoalescedSecondarySub {
                tablet_id: TabletId(t),
                epoch: EPOCH,
                tablet_seq: TabletSeq(2),
                piggybacked_committed_seq: TabletSeq(1),
                origin_epoch: EPOCH,
                origin_seq: TabletSeq(2),
                sub_batch_id: SubBatchId(200 + u128::from(t)),
                payload_sha256: [(t as u8).wrapping_add(200); 32],
                rows: (0..rows_per_tablet)
                    .map(|j| (series_id_for(t, j), (t * 1000 + j) as f64))
                    .collect(),
            })
            .collect();
        let rep_super =
            encode_legacy_coalesced_secondary_frame(rep_lsn, SCOPE, 1_000, 2_000, 0, &rep_entries);
        append_raw_wal_frame(&fs_rep, 1, &rep_super);
        let mut rep = open_with_wal_limit(fs_rep.clone(), 1024 * 1024).unwrap();
        // Confirm secondary WAL carries the legacy-dev uncommitted seq 2 CoalescedBatch super-frame.
        assert_eq!(
            list_raw_frames(&read_raw_wal(&fs_rep, 1))
                .iter()
                .filter(|(_, _, h)| h.kind == WalFrameKind::CoalescedBatch)
                .count(),
            1
        );

        // Rejoin `rep` back to the committed seq 1 cut (discarding its Epoch(1) seq 2 super-frame
        // in lineage while leaving those bytes in the shared WAL), promote to Primary at Epoch(4),
        // write new seq 2 at Epoch(4) and seq 3 at Epoch(5) (regular compact frames, 0 new kind 6).
        for (idx, t) in [1u64, 2].into_iter().enumerate() {
            let tid = TabletId(t);
            let enr = &enrollments[idx];
            rep.apply_role_changes(&[RoleChange::Retain(tid, Epoch(2))])
                .unwrap()
                .pop()
                .unwrap()
                .unwrap();
            let rejoin = Rejoin {
                epoch: Epoch(3),
                cut: enr.cut,
                authoritative: enr.lineage.clone(),
                max_local_by_slot: enr.max_local_by_slot.clone(),
                retry_ledger: enr.retry_ledger.clone(),
                source: NodeId(3),
            };
            assert!(rep.rejoin_secondary(tid, &rejoin).unwrap());
            assert_eq!(rep.promote_to_primary(tid, Epoch(4)).unwrap(), TabletSeq(1));
        }

        assert!(rep
            .submit_node_write_batch(primary_steady_batch(
                &[1, 2],
                rows_per_tablet,
                SCOPE,
                Epoch(4),
                3_000,
                400,
                2.0,
            ))
            .results
            .iter()
            .all(Result::is_ok));
        for t in [1u64, 2] {
            rep.advance_incumbent_epoch(TabletId(t), Epoch(5)).unwrap();
        }
        assert!(rep
            .submit_node_write_batch(primary_steady_batch(
                &[1, 2],
                rows_per_tablet,
                SCOPE,
                Epoch(5),
                4_000,
                500,
                3.0,
            ))
            .results
            .iter()
            .all(Result::is_ok));
        // Still only the 1 original legacy-dev CoalescedBatch frame (0 new kind-6 frames written).
        assert_eq!(
            list_raw_frames(&read_raw_wal(&fs_rep, 1))
                .iter()
                .filter(|(_, _, h)| h.kind == WalFrameKind::CoalescedBatch)
                .count(),
            1
        );

        // Verify pending_primary_replication skips the superseded Epoch(1) secondary super-frame
        // and recovers both Epoch(4) seq 2 and Epoch(5) seq 3 super-frame records cleanly,
        // both before and after sudden power loss.
        let verify_pending = |pool: &PersistentTabletPool<CrashFs, SimClock>| {
            for t in [1u64, 2] {
                let frames = pool
                    .pending_primary_replication(TabletId(t), Epoch(5))
                    .unwrap();
                assert_eq!(frames.len(), 2);
                assert_eq!(frames[0].epoch, Epoch(5));
                assert_eq!(frames[0].tablet_seq, TabletSeq(2));
                assert_eq!(frames[0].samples.len(), rows_per_tablet as usize);
                assert_eq!(
                    frames[0].samples[0].origin,
                    OriginSeq::new(Epoch(4), TabletSeq(2), 0)
                );
                assert_eq!(
                    frames[0].samples[0].value,
                    SampleValue::Float((t * 1000) as f64 * 2.0)
                );
                assert_eq!(frames[1].epoch, Epoch(5));
                assert_eq!(frames[1].tablet_seq, TabletSeq(3));
                assert_eq!(frames[1].samples.len(), rows_per_tablet as usize);
                assert_eq!(
                    frames[1].samples[0].origin,
                    OriginSeq::new(Epoch(5), TabletSeq(3), 0)
                );
                assert_eq!(
                    frames[1].samples[0].value,
                    SampleValue::Float((t * 1000) as f64 * 3.0)
                );
            }
        };
        verify_pending(&rep);
        drop(rep);

        let cold_rep = open_with_wal_limit(fs_rep.crash_image().recover(), 1024 * 1024).unwrap();
        verify_pending(&cold_rep);
    }
}

#[test]
fn coalesced_super_frame_valid_crc_invalid_body_fails_closed_without_truncating() {
    use hourwing_encoding::varint::{put_uvarint, put_varint};

    let rows_per_tablet = COMPACT_FLOAT_MIN_BATCH as u64;
    let build_base_disk = || {
        let fs = CrashFs::new();
        let mut pool = open_with_wal_limit(fs.clone(), 1024 * 1024).unwrap();
        register_tablets_with_role(&mut pool, 2, TabletRole::Primary);
        assert!(pool
            .submit_node_write_batch(primary_define_batch(
                &[1, 2],
                rows_per_tablet,
                SCOPE,
                1_000,
                10,
            ))
            .results
            .iter()
            .all(Result::is_ok));
        pool.advance_committed_seq(TabletId(1), EPOCH, TabletSeq(1))
            .unwrap();
        pool.advance_committed_seq(TabletId(2), EPOCH, TabletSeq(1))
            .unwrap();
        drop(pool);
        fs
    };

    let append_one_primary_sub = |body: &mut Vec<u8>, tid: u64, ep: u64, seq: u64, sb: u128| {
        put_uvarint(body, tid);
        put_uvarint(body, ep);
        put_uvarint(body, seq);
        body.extend_from_slice(&sb.to_le_bytes());
        body.extend_from_slice(&[tid as u8; 32]);
        put_uvarint(body, 1); // n_samples = 1
        let slot = ((tid - 1) * 16) as u16;
        body.extend_from_slice(&slot.to_le_bytes());
        put_uvarint(body, 1); // local = 1
        body.extend_from_slice(&1.0f64.to_bits().to_le_bytes());
    };

    // Build 4 valid-header-CRC + valid-payload-CRC kind-6 frames whose semantic contents are invalid.
    // After seq 1 (LSN 1..=2) + 2 commits (LSN 3..=4), next expected LSN is 5.
    let cases: Vec<(&str, u8, u32, Vec<u8>)> = vec![
        // 1. Wrong flags (0 instead of WAL_FLAG_COMPACT_FLOATS) with intact kind-6 body.
        {
            let mut b = Vec::new();
            b.extend_from_slice(&5u64.to_le_bytes());
            b.push(1);
            put_uvarint(&mut b, 2);
            put_uvarint(&mut b, 1_000);
            put_varint(&mut b, 2_000);
            put_varint(&mut b, 0);
            append_one_primary_sub(&mut b, 1, 1, 2, 101);
            append_one_primary_sub(&mut b, 2, 1, 2, 102);
            ("wrong_flags", 0u8, 2u32, b)
        },
        // 2. Invalid subkind (99).
        {
            let mut b = Vec::new();
            b.extend_from_slice(&5u64.to_le_bytes());
            b.push(99);
            put_uvarint(&mut b, 2);
            put_uvarint(&mut b, 1_000);
            put_varint(&mut b, 2_000);
            put_varint(&mut b, 0);
            append_one_primary_sub(&mut b, 1, 1, 2, 101);
            append_one_primary_sub(&mut b, 2, 1, 2, 102);
            ("invalid_subkind", WAL_FLAG_COMPACT_FLOATS, 2u32, b)
        },
        // 3. Out-of-bounds record_count (1 < 2).
        {
            let mut b = Vec::new();
            b.extend_from_slice(&5u64.to_le_bytes());
            b.push(1);
            put_uvarint(&mut b, 1);
            put_uvarint(&mut b, 1_000);
            put_varint(&mut b, 2_000);
            put_varint(&mut b, 0);
            append_one_primary_sub(&mut b, 1, 1, 2, 101);
            ("record_count_too_small", WAL_FLAG_COMPACT_FLOATS, 1u32, b)
        },
        // 4. First sub-record tablet_id (2) disagrees with outer header tablet_id (1).
        {
            let mut b = Vec::new();
            b.extend_from_slice(&5u64.to_le_bytes());
            b.push(1);
            put_uvarint(&mut b, 2);
            put_uvarint(&mut b, 1_000);
            put_varint(&mut b, 2_000);
            put_varint(&mut b, 0);
            append_one_primary_sub(&mut b, 2, 1, 2, 101);
            append_one_primary_sub(&mut b, 1, 1, 2, 102);
            ("first_subrecord_mismatch", WAL_FLAG_COMPACT_FLOATS, 2u32, b)
        },
    ];

    for (label, flags, ordinal_count, body) in cases {
        let fs = build_base_disk();
        let frame = encode_legacy_kind6_frame_for_test(
            TabletId(1),
            EPOCH,
            TabletSeq(2),
            SCOPE,
            flags,
            ordinal_count,
            &body,
        );

        let file = fs.open(&wal(1), Open::RW).unwrap();
        let base_len = file.metadata().unwrap().len;
        write_all_at(&file, &frame, base_len).unwrap();
        file.sync_all().unwrap();
        drop(file);

        let before_bytes = read_raw_wal(&fs, 1);
        assert_eq!(before_bytes.len() as u64, base_len + frame.len() as u64);

        let cold = fs.crash_image().recover();
        match open_with_wal_limit(cold.clone(), 1024 * 1024) {
            Err(ContractError::CorruptFormat(_)) => {}
            Ok(_) => panic!("{label}: expected CorruptFormat, but open succeeded"),
            Err(other) => panic!("{label}: expected CorruptFormat, got {other:?}"),
        }
        // WAL must NOT be truncated or modified when rejecting a checksum-intact invalid kind-6 frame.
        let after_bytes = read_raw_wal(&cold, 1);
        assert_eq!(
            after_bytes.len(),
            before_bytes.len(),
            "{label}: WAL length must remain unchanged"
        );
        assert_eq!(
            after_bytes, before_bytes,
            "{label}: WAL bytes must remain unchanged"
        );
    }
}

#[test]
fn non_test_library_rejects_kind6_encoding_and_wal_append_with_zero_disk_writes() {
    // Integration tests link against `hourwing-tablet-contract` and `hourwing-tablet-store`
    // compiled with `cfg(not(test))`, verifying the exact production library behavior.
    let legacy_frame = encode_legacy_coalesced_primary_frame(
        10,
        SCOPE,
        1_000,
        2_000,
        0,
        &[
            LegacyCoalescedPrimarySub {
                tablet_id: TabletId(1),
                epoch: EPOCH,
                tablet_seq: TabletSeq(3),
                sub_batch_id: SubBatchId(101),
                payload_sha256: [0x11; 32],
                rows: vec![(SeriesId::encode(SlotId(0), 1).unwrap(), 1.5)],
            },
            LegacyCoalescedPrimarySub {
                tablet_id: TabletId(2),
                epoch: EPOCH,
                tablet_seq: TabletSeq(4),
                sub_batch_id: SubBatchId(102),
                payload_sha256: [0x22; 32],
                rows: vec![(SeriesId::encode(SlotId(16), 1).unwrap(), 2.5)],
            },
        ],
    );

    // Reading / decoding existing on-disk kind-6 bytes must remain intact.
    let (decoded_hdr, payload, consumed) = TabletWalHeader::decode_frame(&legacy_frame).unwrap();
    assert_eq!(decoded_hdr.kind, WalFrameKind::CoalescedBatch);
    assert_eq!(consumed, legacy_frame.len());

    // Public encoding entry points in `hourwing-tablet-contract` must reject kind 6.
    let err = TabletWalHeader::for_payload(
        decoded_hdr.tablet_id,
        decoded_hdr.epoch,
        decoded_hdr.tablet_seq,
        decoded_hdr.scope_id,
        WalFrameKind::CoalescedBatch,
        decoded_hdr.flags,
        decoded_hdr.ordinal_count,
        payload,
    )
    .unwrap_err();
    assert!(
        matches!(err, ContractError::InvalidArgument(msg) if msg.contains("kind-6")),
        "expected kind-6 InvalidArgument from for_payload, got {err:?}"
    );

    let err = decoded_hdr.encode().unwrap_err();
    assert!(
        matches!(err, ContractError::InvalidArgument(msg) if msg.contains("kind-6")),
        "expected kind-6 InvalidArgument from encode, got {err:?}"
    );

    let mut out = Vec::new();
    let err = decoded_hdr.encode_frame(payload, &mut out).unwrap_err();
    assert!(
        matches!(err, ContractError::InvalidArgument(msg) if msg.contains("kind-6")),
        "expected kind-6 InvalidArgument from encode_frame, got {err:?}"
    );
    assert!(out.is_empty());

    // Low-level WAL writers must also reject pre-encoded kind-6 bytes (single or trailing frame)
    // with zero bytes written to the WAL segment.
    let fs = CrashFs::new();
    hourwing_faultfs::protocol::ensure_dir_durable(&fs, Path::new(ROOT)).unwrap();
    let mut writer = hourwing_tablet_store::SharedWalWriter::open_recovered(
        &fs,
        PathBuf::from(ROOT),
        4096,
        1,
        10,
        Default::default(),
        9,
        Vec::new(),
    )
    .unwrap();
    let before_wal = read_raw_wal(&fs, 1);
    assert_eq!(
        before_wal.len(),
        hourwing_tablet_contract::WAL_SEGMENT_HEADER_LEN
    );

    let err = writer
        .append_encoded_durable(
            &fs,
            &legacy_frame,
            11,
            &[(TabletId(1), TabletSeq(3)), (TabletId(2), TabletSeq(4))],
        )
        .unwrap_err();
    assert!(
        matches!(err, ContractError::InvalidArgument(msg) if msg.contains("kind-6")),
        "expected kind-6 InvalidArgument from append_encoded_durable, got {err:?}"
    );
    assert_eq!(read_raw_wal(&fs, 1), before_wal);
    assert_eq!(writer.next_node_lsn(), 10);
    assert_eq!(writer.total_syncs(), 0);

    // Also reject a multi-frame batch where a valid frame precedes a kind-6 frame.
    let mut valid_body = 10u64.to_le_bytes().to_vec();
    valid_body.push(3u8);
    hourwing_encoding::varint::put_uvarint(&mut valid_body, 1);
    let valid_hdr = TabletWalHeader::for_payload(
        TabletId(1),
        EPOCH,
        TabletSeq::ZERO,
        ScopeId::DEFAULT,
        WalFrameKind::Fence,
        0,
        0,
        &valid_body,
    )
    .unwrap();
    let mut mixed_batch = Vec::new();
    valid_hdr
        .encode_frame(&valid_body, &mut mixed_batch)
        .unwrap();
    mixed_batch.extend_from_slice(&legacy_frame);

    let err = writer
        .append_encoded_durable(&fs, &mixed_batch, 12, &[])
        .unwrap_err();
    assert!(
        matches!(err, ContractError::InvalidArgument(msg) if msg.contains("kind-6")),
        "expected kind-6 InvalidArgument on mixed batch, got {err:?}"
    );
    assert_eq!(read_raw_wal(&fs, 1), before_wal);
    assert_eq!(writer.next_node_lsn(), 10);
    assert_eq!(writer.total_syncs(), 0);

    // WalIo::flush_encoded_batch must reject before queueing or poisoning.
    let wal_io = hourwing_tablet_store::WalIo::new(writer);
    let err = wal_io
        .flush_encoded_batch(&fs, 10, 11, legacy_frame, Vec::new())
        .unwrap_err();
    assert!(
        matches!(err, ContractError::InvalidArgument(msg) if msg.contains("kind-6")),
        "expected kind-6 InvalidArgument from flush_encoded_batch, got {err:?}"
    );
    assert_eq!(read_raw_wal(&fs, 1), before_wal);
    assert_eq!(wal_io.last_durable_node_lsn(), 9);
}
