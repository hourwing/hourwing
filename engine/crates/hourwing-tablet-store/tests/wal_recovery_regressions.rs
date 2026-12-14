// SPDX-License-Identifier: Apache-2.0
//! Deterministic adversarial regression tests for V3 review items:
//! - `S2-STORE-1`: `tablet_seq == 0` control-frame WAL GC barrier & no premature `unlink` in `open_shared`
//!   before `HWTBMAN1` is atomically persisted (`double power loss` zero-rollback guarantee).
//! - `S2-STORE-2`: mid-rotation trailing `TornSegmentHeader` (0B or partial/corrupt 32B header) never
//!   causes the predecessor segment to enter both `active_segment_seq` and `closed_segments` or get
//!   unlinked while active.
//! - `S1-STORE-3`: Fail-Closed `ContractError::CorruptFormat` on non-tail closed WAL corruption,
//!   corruption/truncation at `<= manifest_node_lsn`, missing WAL segments, or `checkpoint_cut_seq`
//!   sequence gaps, while preserving unconfirmed torn-tail healing at `> manifest_node_lsn`.

use hourwing_faultfs::{read_exact_at, write_all_at, CrashFs, File, Fs, Open};
use hourwing_tablet_contract::format::{TabletWalSegmentHeader, WAL_SEGMENT_HEADER_LEN};
use hourwing_tablet_contract::{
    CanonicalLabel, CommittedReadView, ContractError, CoverageManifest, Epoch,
    ExportedRetryLedgerEntry, NodeReplicateBatch, NodeWriteBatch, OriginSeq, ReadWatermark,
    RetryLedgerKey, SampleValue, ScopeGroupId, ScopeId, SimClock, SimStepEngine, SlotId, SlotRange,
    SubBatchId, SubBatchReceipt, TabletId, TabletRegistration, TabletReplicateFrame, TabletRole,
    TabletSeq, TabletStorageEngine, TabletWriteSubBatch, TimeRange, TimedSample,
};
use hourwing_tablet_store::{
    scan_wal_segment, wal_segment_filename, PersistentTabletPool, SegmentScanOutcome,
    TabletPoolConfig, WalRecordPayload,
};
use std::path::Path;
use std::sync::Arc;

fn wal_exists(fs: &CrashFs, dir: &str, seg_seq: u64) -> bool {
    let p = Path::new(dir).join(wal_segment_filename(seg_seq));
    fs.open(&p, Open::READ).is_ok()
}

#[allow(clippy::too_many_arguments)]
fn make_large_sub_batch(
    pool: &mut PersistentTabletPool<CrashFs, SimClock>,
    tablet_id: TabletId,
    epoch: Epoch,
    scope_id: ScopeId,
    slot: SlotId,
    sub_batch_id: u128,
    metric_prefix: &str,
    series_count: usize,
) -> TabletWriteSubBatch {
    let mut defs = Vec::with_capacity(series_count);
    let mut samples = Vec::with_capacity(series_count);
    for i in 0..series_count {
        let labels = vec![
            CanonicalLabel::new("__name__", format!("{metric_prefix}_metric_{i:04}")).expect("lbl"),
            CanonicalLabel::new("host", format!("node-{i:04}.prod.cluster.internal")).expect("lbl"),
        ];
        let (def, is_new) = pool
            .allocate_series(tablet_id, scope_id, slot, labels, OriginSeq::ZERO)
            .expect("alloc");
        if is_new {
            defs.push(def.clone());
        }
        samples.push((
            def.series_id,
            10_000 + i as i64,
            SampleValue::Float(i as f64 + 0.5),
        ));
    }
    TabletWriteSubBatch {
        tablet_id,
        epoch,
        scope_id,
        sub_batch_id: SubBatchId(sub_batch_id),
        payload_sha256: [sub_batch_id as u8; 32],
        series_defs: defs,
        samples,
        exemplars: Vec::new(),
    }
}

#[test]
fn s2_store_1_fence_and_all_zero_seq_control_frames_survive_double_power_loss_and_reclaim_after_checkpoint(
) {
    let clock = Arc::new(SimClock::new(2_000_000));
    let fs = CrashFs::new();
    let cfg = TabletPoolConfig {
        max_wal_segment_bytes: 4096,
        ..TabletPoolConfig::default()
    };

    // --- Part A: Exact V3 counterexample (`Fence(Epoch(5))` in `wal-1` -> rotate to `wal-2` -> 2x crash) ---
    {
        let mut pool =
            PersistentTabletPool::open(fs.clone(), "/s2_a", Arc::clone(&clock), cfg).expect("open");
        let r1 = SlotRange::new(0, 127).expect("r1");
        let r2 = SlotRange::new(128, 255).expect("r2");
        for (tid, sr) in [(TabletId(1), r1), (TabletId(2), r2)] {
            pool.register_tablet(TabletRegistration::standard(
                ScopeGroupId::SHARED,
                tid,
                sr,
                Epoch(1),
                TabletRole::Primary,
                CoverageManifest::new_full(ScopeGroupId::SHARED, tid, sr, Epoch(1)),
            ))
            .expect("register");
        }

        // Write `Fence(Epoch(5))` (`tablet_seq == 0`) on `TabletId(2)` into `wal-1`.
        let fenced = pool
            .fence_tablet(TabletId(2), Epoch(5))
            .expect("fence T2 to Epoch(5)");
        assert_eq!(fenced, Epoch(5));
        assert_eq!(pool.active_wal_segment_seq(), 1);

        // Large batch on `TabletId(1)` exceeds 4096B -> rotates `wal-1` (containing ONLY `Fence(Epoch(5))`!)
        // into `closed_segments` and writes `TabletId(1)` batch into `wal-2`.
        let big_sub = make_large_sub_batch(
            &mut pool,
            TabletId(1),
            Epoch(1),
            ScopeId(2),
            SlotId(1),
            101,
            "rot",
            60,
        );
        let out = pool.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![big_sub],
        });
        assert!(out.results[0].is_ok());
        assert_eq!(pool.active_wal_segment_seq(), 2);
        assert!(wal_exists(&fs, "/s2_a", 1));
        assert!(wal_exists(&fs, "/s2_a", 2));

        // Power loss #1 -> `open` WITHOUT rewriting `MANIFEST`!
        let fs_crash1 = fs.crash_image().recover();
        let pool_recover1 =
            PersistentTabletPool::open(fs_crash1.clone(), "/s2_a", Arc::clone(&clock), cfg)
                .expect("open after crash #1");
        let f2_after_1 = pool_recover1
            .tablet_fence_state(TabletId(2))
            .expect("T2 fence after crash #1");
        assert_eq!(f2_after_1.fenced_epoch, Epoch(5));
        assert_eq!(f2_after_1.role, TabletRole::FencedIsolate);
        assert!(
            wal_exists(&fs_crash1, "/s2_a", 1),
            "open_shared MUST NOT unlink wal-1 before MANIFEST advances manifest_node_lsn"
        );
        assert_eq!(pool_recover1.closed_wal_segments().len(), 1);
        assert_eq!(pool_recover1.closed_wal_segments()[0].span.segment_seq, 1);

        // Power loss #2 BEFORE any `MANIFEST` rewrite -> `open` again!
        drop(pool_recover1);
        let fs_crash2 = fs_crash1.crash_image().recover();
        let mut pool_recover2 =
            PersistentTabletPool::open(fs_crash2.clone(), "/s2_a", Arc::clone(&clock), cfg)
                .expect("open after crash #2");
        let f2_after_2 = pool_recover2
            .tablet_fence_state(TabletId(2))
            .expect("T2 fence after crash #2");
        assert_eq!(
            f2_after_2.fenced_epoch,
            Epoch(5),
            "TabletId(2).fenced_epoch must NEVER roll back on second power loss"
        );
        assert_eq!(f2_after_2.role, TabletRole::FencedIsolate);

        // Now explicitly publish checkpoint/MANIFEST -> `wal-1` and `wal-2` MUST be reclaimed cleanly!
        pool_recover2
            .sim_step_checkpoint_l0()
            .expect("checkpoint l0 publishes MANIFEST and reclaims closed WALs");
        assert!(!wal_exists(&fs_crash2, "/s2_a", 1));
        assert!(!wal_exists(&fs_crash2, "/s2_a", 2));
        assert!(pool_recover2.closed_wal_segments().is_empty());

        // Power loss #3 after checkpoint -> `Epoch(5)` is now durably preserved in `HWTBMAN1`!
        let fs_crash3 = fs_crash2.crash_image().recover();
        let pool_recover3 = PersistentTabletPool::open(fs_crash3, "/s2_a", Arc::clone(&clock), cfg)
            .expect("open after crash #3");
        let f2_after_3 = pool_recover3.tablet_fence_state(TabletId(2)).expect("T2");
        assert_eq!(f2_after_3.fenced_epoch, Epoch(5));
        assert_eq!(f2_after_3.role, TabletRole::FencedIsolate);
    }

    // --- Part B: All remaining `tablet_seq == 0` control frames survive double power loss ---
    // Covers `PromoteToPrimary`, `MarkRetainedSource`, `AdvanceCommitted`, `PromoteLearnerToSecondary`,
    // `AdvanceIncumbentEpoch`, and `InstallPortableRetryLedger`.
    {
        let fs_b = CrashFs::new();
        let mut pool = PersistentTabletPool::open(fs_b.clone(), "/s2_b", Arc::clone(&clock), cfg)
            .expect("open b");

        let sr = |idx: u16| SlotRange::new(idx * 16, idx * 16 + 15).expect("sr");
        // T1: Primary (driver for WAL rotation)
        // T2: Secondary -> PromoteToPrimary(Epoch(3))
        // T3: Primary -> MarkRetainedSource(Some(ReadWatermark(Epoch(1), TabletSeq(1))))
        // T4: Primary -> AdvanceCommitted(TabletSeq(1)) AFTER checkpointing uncommitted seq 1
        // T5: Primary -> AdvanceIncumbentEpoch(Epoch(4)) + InstallPortableRetryLedger
        // T6: Learner (caught up) -> PromoteLearnerToSecondary(Epoch(2))
        for (tid, idx, role) in [
            (TabletId(1), 0, TabletRole::Primary),
            (TabletId(2), 1, TabletRole::Secondary),
            (TabletId(3), 2, TabletRole::Primary),
            (TabletId(4), 3, TabletRole::Primary),
            (TabletId(5), 4, TabletRole::Primary),
            (TabletId(6), 5, TabletRole::Learner),
        ] {
            pool.register_tablet(TabletRegistration::standard(
                ScopeGroupId::SHARED,
                tid,
                sr(idx),
                Epoch(1),
                role,
                CoverageManifest::new_full(ScopeGroupId::SHARED, tid, sr(idx), Epoch(1)),
            ))
            .expect("reg");
        }

        // Seed seq 1 on T2 (uncommitted Secondary), T3 (committed Primary), T4 (uncommitted Primary),
        // then checkpoint L0 so `wal-1` is rotated and reclaimed, leaving a clean empty active segment (`wal-2`).
        let (def3, _) = pool
            .allocate_series(
                TabletId(3),
                ScopeId(2),
                SlotId(32),
                vec![CanonicalLabel::new("__name__", "t3").expect("l")],
                OriginSeq::ZERO,
            )
            .expect("a3");
        let (def4, _) = pool
            .allocate_series(
                TabletId(4),
                ScopeId(2),
                SlotId(48),
                vec![CanonicalLabel::new("__name__", "t4").expect("l")],
                OriginSeq::ZERO,
            )
            .expect("a4");
        let def2 = hourwing_tablet_contract::SeriesDef::new(
            ScopeId(2),
            hourwing_tablet_contract::SeriesId::encode(SlotId(16), 1).expect("sid"),
            vec![CanonicalLabel::new("__name__", "t2").expect("l")],
            OriginSeq::new(Epoch(1), TabletSeq(1), 0),
        )
        .expect("def2");

        pool.apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![TabletReplicateFrame {
                tablet_id: TabletId(2),
                epoch: Epoch(1),
                scope_id: ScopeId(2),
                tablet_seq: TabletSeq(1),
                sub_batch_id: SubBatchId(201),
                payload_sha256: [0x21; 32],
                piggybacked_committed_seq: TabletSeq::ZERO,
                inline_series_defs: vec![def2.clone()],
                samples: vec![TimedSample {
                    series_id: def2.series_id,
                    timestamp_ms: 1_000,
                    start_timestamp_ms: 0,
                    value: SampleValue::Float(22.0),
                    origin: OriginSeq::new(Epoch(1), TabletSeq(1), 0),
                }],
                exemplars: Vec::new(),
            }],
        })
        .results[0]
            .as_ref()
            .expect("rep t2");

        let w_out = pool.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![
                TabletWriteSubBatch {
                    tablet_id: TabletId(3),
                    epoch: Epoch(1),
                    scope_id: ScopeId(2),
                    sub_batch_id: SubBatchId(301),
                    payload_sha256: [0x31; 32],
                    series_defs: vec![def3.clone()],
                    samples: vec![(def3.series_id, 1_000, SampleValue::Float(33.0))],
                    exemplars: Vec::new(),
                },
                TabletWriteSubBatch {
                    tablet_id: TabletId(4),
                    epoch: Epoch(1),
                    scope_id: ScopeId(2),
                    sub_batch_id: SubBatchId(401),
                    payload_sha256: [0x41; 32],
                    series_defs: vec![def4.clone()],
                    samples: vec![(def4.series_id, 1_000, SampleValue::Float(44.0))],
                    exemplars: Vec::new(),
                },
            ],
        });
        assert!(w_out.results.iter().all(|r| r.is_ok()));
        pool.advance_committed_seq(TabletId(3), Epoch(1), TabletSeq(1))
            .expect("commit t3");

        // Checkpoint L0 so active segment rotates cleanly to empty `wal-2` (`per_tablet_max_seq = {}`).
        pool.sim_step_checkpoint_l0().expect("initial checkpoint");
        let control_seg = pool.active_wal_segment_seq();

        // Emit ONLY `tablet_seq == 0` control frames into `wal-<control_seg>`!
        let t2_committed = pool
            .promote_to_primary(TabletId(2), Epoch(3))
            .expect("promote T2 to Primary");
        assert_eq!(t2_committed, TabletSeq(1));

        let clamp = ReadWatermark::new(Epoch(1), TabletSeq(1));
        pool.mark_retained_source(TabletId(3), Some(clamp))
            .expect("mark T3 RetainedSource");

        pool.advance_committed_seq(TabletId(4), Epoch(1), TabletSeq(1))
            .expect("advance T4 committed_seq");

        pool.advance_incumbent_epoch(TabletId(5), Epoch(4))
            .expect("advance T5 incumbent epoch");
        let portable_entry = ExportedRetryLedgerEntry {
            key: RetryLedgerKey::new(ScopeId(2), SubBatchId(5555)),
            payload_sha256: [0x55; 32],
            receipt: SubBatchReceipt {
                epoch: Epoch(4),
                tablet_seq: TabletSeq(0),
            },
            age_ms: 100,
        };
        pool.install_portable_retry_ledger(TabletId(5), &[portable_entry])
            .expect("install portable ledger on T5");

        pool.promote_learner_to_secondary(TabletId(6), Epoch(2))
            .expect("promote T6 Learner -> Secondary");

        // Rotate `wal-<control_seg>` into `closed_segments` via a >4096B batch on T1!
        let rot_batch = make_large_sub_batch(
            &mut pool,
            TabletId(1),
            Epoch(1),
            ScopeId(2),
            SlotId(1),
            999,
            "rotb",
            60,
        );
        assert!(pool
            .submit_node_write_batch(NodeWriteBatch {
                sub_batches: vec![rot_batch],
            })
            .results[0]
            .is_ok());
        assert_eq!(pool.active_wal_segment_seq(), control_seg + 1);

        // Crash #1 -> open -> Crash #2 -> open (WITHOUT rewriting `MANIFEST`)!
        let img1 = fs_b.crash_image().recover();
        let p1 = PersistentTabletPool::open(img1.clone(), "/s2_b", Arc::clone(&clock), cfg)
            .expect("open 1");
        assert!(wal_exists(&img1, "/s2_b", control_seg));
        drop(p1);

        let img2 = img1.crash_image().recover();
        let mut p2 = PersistentTabletPool::open(img2.clone(), "/s2_b", Arc::clone(&clock), cfg)
            .expect("open 2");

        // Assert zero rollback across every single control-frame mutation!
        let f2 = p2.tablet_fence_state(TabletId(2)).expect("f2");
        assert_eq!(f2.role, TabletRole::Primary);
        assert_eq!(f2.installed_epoch, Epoch(3));
        assert_eq!(f2.committed_seq, TabletSeq(1));

        let f3 = p2.tablet_fence_state(TabletId(3)).expect("f3");
        assert_eq!(f3.role, TabletRole::RetainedSource);
        assert_eq!(f3.donor_clamp, Some(clamp));

        let f4 = p2.tablet_fence_state(TabletId(4)).expect("f4");
        assert_eq!(f4.committed_seq, TabletSeq(1));
        for tablet in [TabletId(2), TabletId(4)] {
            assert_eq!(
                p2.tablet_coverage(tablet).unwrap().covered_time_ranges(),
                &[TimeRange::inclusive(1_000, 1_000).unwrap()]
            );
        }
        let v4 = p2
            .open_read_view(
                TabletId(4),
                ScopeId(2),
                ReadWatermark::new(Epoch(1), TabletSeq(1)),
            )
            .expect("v4");
        assert_eq!(
            v4.query_series_samples(def4.series_id, TimeRange::inclusive(0, 2_000).expect("tr"))
                .expect("q4")
                .len(),
            1
        );

        let f5 = p2.tablet_fence_state(TabletId(5)).expect("f5");
        assert_eq!(f5.installed_epoch, Epoch(4));
        assert_eq!(f5.fenced_epoch, Epoch(4));
        let dup_out = p2.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![TabletWriteSubBatch {
                tablet_id: TabletId(5),
                epoch: Epoch(4),
                scope_id: ScopeId(2),
                sub_batch_id: SubBatchId(5555),
                payload_sha256: [0x55; 32],
                series_defs: Vec::new(),
                samples: Vec::new(),
                exemplars: Vec::new(),
            }],
        });
        let dup_ack = dup_out.results[0].as_ref().expect("dup ack");
        assert!(dup_ack.deduplicated_from_ledger);

        let f6 = p2.tablet_fence_state(TabletId(6)).expect("f6");
        assert_eq!(f6.role, TabletRole::Secondary);
        assert_eq!(f6.installed_epoch, Epoch(2));

        // Explicit checkpoint publishes MANIFEST and reclaims `control_seg`!
        p2.sim_step_checkpoint_l0().expect("cp2");
        assert!(!wal_exists(&img2, "/s2_b", control_seg));
    }
}

#[test]
fn s2_store_2_mid_rotation_torn_header_never_duplicates_active_segment_or_unlinks_live_wal() {
    let clock = Arc::new(SimClock::new(3_000_000));
    let cfg = TabletPoolConfig {
        max_wal_segment_bytes: 4096,
        ..TabletPoolConfig::default()
    };

    // Test 0-byte, 12-byte partial header, and 32-byte bad-CRC header on `wal-2`.
    for torn_header_bytes in [
        Vec::new(),
        b"HWTBWAL1\x01\x00\x00\x00".to_vec(),
        vec![0xa5u8; WAL_SEGMENT_HEADER_LEN],
    ] {
        let fs = CrashFs::new();
        let mut pool =
            PersistentTabletPool::open(fs.clone(), "/s2_2", Arc::clone(&clock), cfg).expect("open");

        let r1 = SlotRange::new(0, 127).expect("r1");
        let r2 = SlotRange::new(128, 255).expect("r2");
        for (tid, sr) in [(TabletId(1), r1), (TabletId(2), r2)] {
            pool.register_tablet(TabletRegistration::standard(
                ScopeGroupId::SHARED,
                tid,
                sr,
                Epoch(1),
                TabletRole::Primary,
                CoverageManifest::new_full(ScopeGroupId::SHARED, tid, sr, Epoch(1)),
            ))
            .expect("reg");
        }

        // Write `T1` data into `wal-1`.
        let (def1, _) = pool
            .allocate_series(
                TabletId(1),
                ScopeId(2),
                SlotId(1),
                vec![CanonicalLabel::new("__name__", "t1_m").expect("l")],
                OriginSeq::ZERO,
            )
            .expect("a1");
        assert!(pool
            .submit_node_write_batch(NodeWriteBatch {
                sub_batches: vec![TabletWriteSubBatch {
                    tablet_id: TabletId(1),
                    epoch: Epoch(1),
                    scope_id: ScopeId(2),
                    sub_batch_id: SubBatchId(1),
                    payload_sha256: [1; 32],
                    series_defs: vec![def1.clone()],
                    samples: vec![(def1.series_id, 1_000, SampleValue::Float(10.0))],
                    exemplars: Vec::new(),
                }],
            })
            .results[0]
            .is_ok());
        drop(pool);

        // Simulate mid-rotation crash that created `wal-2` with 0B or torn 32B header!
        let wal2_path = Path::new("/s2_2").join(wal_segment_filename(2));
        {
            let f2 = fs.open(&wal2_path, Open::NEW).expect("create torn wal-2");
            if !torn_header_bytes.is_empty() {
                write_all_at(&f2, &torn_header_bytes, 0).expect("write torn header");
            }
            f2.sync_all().expect("sync torn wal-2");
            fs.sync_dir(Path::new("/s2_2")).expect("sync_dir");
        }

        // Crash #1 -> `open`: `wal-2` must be stripped FIRST, keeping `wal-1` ONLY in `active_segment_seq`!
        let fs_rec1 = fs.crash_image().recover();
        let mut pool1 =
            PersistentTabletPool::open(fs_rec1.clone(), "/s2_2", Arc::clone(&clock), cfg)
                .expect("open after mid-rotation torn wal-2");
        assert!(!wal_exists(&fs_rec1, "/s2_2", 2));
        assert_eq!(pool1.active_wal_segment_seq(), 1);
        assert!(
            pool1.closed_wal_segments().is_empty(),
            "active wal-1 must NEVER appear in closed_wal_segments"
        );

        // `T2` appends and commits new data into active `wal-1`.
        let (def2, _) = pool1
            .allocate_series(
                TabletId(2),
                ScopeId(3),
                SlotId(129),
                vec![CanonicalLabel::new("__name__", "t2_live").expect("l")],
                OriginSeq::ZERO,
            )
            .expect("a2");
        assert!(pool1
            .submit_node_write_batch(NodeWriteBatch {
                sub_batches: vec![TabletWriteSubBatch {
                    tablet_id: TabletId(2),
                    epoch: Epoch(1),
                    scope_id: ScopeId(3),
                    sub_batch_id: SubBatchId(2),
                    payload_sha256: [2; 32],
                    series_defs: vec![def2.clone()],
                    samples: vec![
                        (def2.series_id, 2_000, SampleValue::Float(42.0)),
                        (def2.series_id, 3_000, SampleValue::Float(84.0)),
                    ],
                    exemplars: Vec::new(),
                }],
            })
            .results[0]
            .is_ok());
        pool1
            .advance_committed_seq(TabletId(2), Epoch(1), TabletSeq(1))
            .expect("commit t2 seq 1");

        // `remove_tablet(T1)` publishes `HWTBMAN1` and runs closed-segment GC -> MUST NOT unlink live `wal-1`!
        pool1.remove_tablet(TabletId(1)).expect("remove T1");
        assert!(
            wal_exists(&fs_rec1, "/s2_2", 1),
            "active wal-1 must NEVER be unlinked by remove_tablet GC"
        );

        // Append one more write on `T2` into `wal-1` after `remove_tablet(T1)` so `wal-1` also carries
        // post-MANIFEST durable frames!
        assert!(pool1
            .submit_node_write_batch(NodeWriteBatch {
                sub_batches: vec![TabletWriteSubBatch {
                    tablet_id: TabletId(2),
                    epoch: Epoch(1),
                    scope_id: ScopeId(3),
                    sub_batch_id: SubBatchId(3),
                    payload_sha256: [3; 32],
                    series_defs: Vec::new(),
                    samples: vec![(def2.series_id, 4_000, SampleValue::Float(126.0))],
                    exemplars: Vec::new(),
                }],
            })
            .results[0]
            .is_ok());
        pool1
            .advance_committed_seq(TabletId(2), Epoch(1), TabletSeq(2))
            .expect("commit t2 seq 2");

        // Crash #2 -> `open`: `wal-1` is intact and 100% of `T2` samples read back!
        let fs_rec2 = fs_rec1.crash_image().recover();
        let pool2 = PersistentTabletPool::open(fs_rec2, "/s2_2", Arc::clone(&clock), cfg)
            .expect("open after remove_tablet + crash");
        let view = pool2
            .open_read_view(
                TabletId(2),
                ScopeId(3),
                ReadWatermark::new(Epoch(1), TabletSeq(2)),
            )
            .expect("view t2");
        let pts = view
            .query_series_samples(def2.series_id, TimeRange::inclusive(0, 10_000).expect("tr"))
            .expect("query t2");
        assert_eq!(pts.len(), 3);
        assert_eq!(pts[0].value, SampleValue::Float(42.0));
        assert_eq!(pts[1].value, SampleValue::Float(84.0));
        assert_eq!(pts[2].value, SampleValue::Float(126.0));
    }

    // Also verify: a NON-tail `TornSegmentHeader` (`wal-1` corrupt header when `wal-2` exists) MUST fail-closed!
    {
        let fs = CrashFs::new();
        let mut pool = PersistentTabletPool::open(fs.clone(), "/s2_2_bad", Arc::clone(&clock), cfg)
            .expect("open");
        let r1 = SlotRange::new(0, 127).expect("r1");
        pool.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            TabletId(1),
            r1,
            Epoch(1),
            TabletRole::Primary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(1), r1, Epoch(1)),
        ))
        .expect("reg");
        let b1 = make_large_sub_batch(
            &mut pool,
            TabletId(1),
            Epoch(1),
            ScopeId(2),
            SlotId(1),
            11,
            "m1",
            40,
        );
        let b2 = make_large_sub_batch(
            &mut pool,
            TabletId(1),
            Epoch(1),
            ScopeId(2),
            SlotId(1),
            12,
            "m2",
            60,
        );
        assert!(pool
            .submit_node_write_batch(NodeWriteBatch {
                sub_batches: vec![b1]
            })
            .results[0]
            .is_ok());
        assert!(pool
            .submit_node_write_batch(NodeWriteBatch {
                sub_batches: vec![b2]
            })
            .results[0]
            .is_ok());
        assert_eq!(pool.active_wal_segment_seq(), 2);
        drop(pool);

        // Corrupt 1 bit in `wal-1`'s 32B segment header!
        let wal1_path = Path::new("/s2_2_bad").join(wal_segment_filename(1));
        let f1 = fs.open(&wal1_path, Open::RW).expect("open wal-1");
        let mut b = [0u8; 1];
        read_exact_at(&f1, &mut b, 0).expect("read");
        b[0] ^= 0x01;
        write_all_at(&f1, &b, 0).expect("flip");
        f1.sync_all().expect("sync");

        let err = match PersistentTabletPool::open(fs, "/s2_2_bad", Arc::clone(&clock), cfg) {
            Ok(_) => panic!("expected CorruptFormat on non-tail TornSegmentHeader"),
            Err(e) => e,
        };
        assert!(
            matches!(err, ContractError::CorruptFormat(_)),
            "expected CorruptFormat, got {err:?}"
        );
    }
}

#[test]
fn committed_coverage_after_reopen_preserves_legacy_row_origin_fallback() {
    let tablet = TabletId(1);
    let epoch = Epoch(1);
    let scope = ScopeId(2);
    let slots = SlotRange::new(0, 127).unwrap();
    let series = hourwing_tablet_contract::SeriesId::encode(SlotId(1), 1).unwrap();
    let config = TabletPoolConfig::default();
    let clock = Arc::new(SimClock::new(1_000));
    let dir = "/coverage-replay";

    for legacy in [false, true] {
        let fs = CrashFs::new();
        let open = || PersistentTabletPool::open(fs.clone(), dir, clock.clone(), config).unwrap();
        let mut pool = open();
        pool.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            tablet,
            slots,
            epoch,
            TabletRole::Primary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, tablet, slots, epoch),
        ))
        .unwrap();
        let wal_path = Path::new(dir).join(wal_segment_filename(pool.active_wal_segment_seq()));
        drop(pool);

        let mut encoded = Vec::new();
        for (seq, timestamp_ms) in [(1, 1_000), (2, 9_000)] {
            let series_defs = if seq == 1 {
                vec![hourwing_tablet_contract::SeriesDef::new(
                    scope,
                    series,
                    vec![CanonicalLabel::new("__name__", "coverage").unwrap()],
                    OriginSeq::new(epoch, TabletSeq(1), 0),
                )
                .unwrap()]
            } else {
                Vec::new()
            };
            // The on-disk decoder accepts this mismatch; the live replica path rejects it.
            let row_seq = if legacy { 2 } else { seq };
            let payload = WalRecordPayload::PrimaryWrite {
                recorded_at: hourwing_tablet_contract::MonoMillis(1_000),
                sub_batch_id: SubBatchId(u128::from(seq)),
                payload_sha256: [seq as u8; 32],
                series_defs,
                samples: vec![TimedSample {
                    series_id: series,
                    timestamp_ms,
                    start_timestamp_ms: 0,
                    value: SampleValue::Float(1.0),
                    origin: OriginSeq::new(epoch, TabletSeq(row_seq), 0),
                }],
                exemplars: Vec::new(),
            };
            let (header, body) = payload
                .encode_with_lsn(seq, tablet, epoch, TabletSeq(seq), scope)
                .unwrap();
            header.encode_frame(&body, &mut encoded).unwrap();
        }
        let file = fs.open(&wal_path, Open::RW).unwrap();
        write_all_at(&file, &encoded, WAL_SEGMENT_HEADER_LEN as u64).unwrap();
        file.sync_all().unwrap();
        drop(file);

        let check_product_open = || {
            let result = PersistentTabletPool::open_product(fs.clone(), dir, clock.clone(), config);
            if legacy {
                assert!(matches!(
                    result,
                    Err(ContractError::CorruptFormat(
                        "sample sequence disagrees with WAL frame"
                    ))
                ));
                let file = fs.open(&wal_path, Open::READ).unwrap();
                let mut bytes = vec![0; encoded.len()];
                read_exact_at(&file, &mut bytes, WAL_SEGMENT_HEADER_LEN as u64).unwrap();
                assert_eq!(bytes, encoded, "a bad sequence is not a torn tail");
            } else {
                drop(result.unwrap());
            }
        };
        check_product_open();
        let mut pool = open();
        // Publish the two durable writes without draining their uncommitted staging rows.
        let other = TabletId(2);
        let other_slots = SlotRange::new(128, 255).unwrap();
        pool.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            other,
            other_slots,
            epoch,
            TabletRole::Primary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, other, other_slots, epoch),
        ))
        .unwrap();
        drop(pool);

        check_product_open();
        let mut pool = open();
        assert_eq!(pool.maintenance_backlog().0, 2);
        assert!(pool
            .tablet_coverage(tablet)
            .unwrap()
            .covered_time_ranges()
            .is_empty());
        pool.advance_committed_seq(tablet, epoch, TabletSeq(1))
            .unwrap();
        let bounds = |pool: &PersistentTabletPool<CrashFs, SimClock>, seq| {
            let rows = pool
                .open_inspection_read(
                    tablet,
                    scope,
                    ReadWatermark::new(epoch, TabletSeq(seq)),
                    Some(TimeRange::inclusive(i64::MIN, i64::MAX).unwrap()),
                )
                .unwrap()
                .read()
                .unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].0.series_id, series);
            rows[0].1
        };
        assert_eq!(
            bounds(&pool, 1),
            (!legacy).then(|| TimeRange::inclusive(1_000, 1_000).unwrap())
        );
        pool.advance_committed_seq(tablet, epoch, TabletSeq(2))
            .unwrap();
        assert_eq!(
            bounds(&pool, 2),
            Some(TimeRange::inclusive(1_000, 9_000).unwrap())
        );
        let expected = if legacy {
            vec![TimeRange::inclusive(1_000, 9_000).unwrap()]
        } else {
            vec![
                TimeRange::inclusive(1_000, 1_000).unwrap(),
                TimeRange::inclusive(9_000, 9_000).unwrap(),
            ]
        };
        assert_eq!(
            pool.tablet_coverage(tablet).unwrap().covered_time_ranges(),
            expected.as_slice()
        );
        drop(pool);
        assert_eq!(
            open()
                .tablet_coverage(tablet)
                .unwrap()
                .covered_time_ranges(),
            expected.as_slice()
        );
    }
}

#[test]
fn s1_store_3_non_tail_and_confirmed_wal_corruption_or_gaps_fail_closed_while_unconfirmed_tail_heals(
) {
    let clock = Arc::new(SimClock::new(4_000_000));
    let cfg = TabletPoolConfig {
        max_wal_segment_bytes: 4096,
        ..TabletPoolConfig::default()
    };

    // --- Case ①: 1-bit flip inside a closed non-tail WAL segment (`wal-1` when `wal-2` exists) ---
    {
        let fs = CrashFs::new();
        let mut pool = PersistentTabletPool::open(fs.clone(), "/s1_case1", Arc::clone(&clock), cfg)
            .expect("open");
        let r1 = SlotRange::new(0, 127).expect("r1");
        pool.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            TabletId(1),
            r1,
            Epoch(1),
            TabletRole::Primary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(1), r1, Epoch(1)),
        ))
        .expect("reg");

        let b1 = make_large_sub_batch(
            &mut pool,
            TabletId(1),
            Epoch(1),
            ScopeId(2),
            SlotId(1),
            1,
            "c1a",
            35,
        );
        let b2 = make_large_sub_batch(
            &mut pool,
            TabletId(1),
            Epoch(1),
            ScopeId(2),
            SlotId(1),
            2,
            "c1b",
            60,
        );
        assert!(pool
            .submit_node_write_batch(NodeWriteBatch {
                sub_batches: vec![b1]
            })
            .results[0]
            .is_ok());
        assert!(pool
            .submit_node_write_batch(NodeWriteBatch {
                sub_batches: vec![b2]
            })
            .results[0]
            .is_ok());
        assert_eq!(pool.active_wal_segment_seq(), 2);
        drop(pool);

        let wal1_path = Path::new("/s1_case1").join(wal_segment_filename(1));
        let orig_len = fs
            .open(&wal1_path, Open::READ)
            .expect("open")
            .metadata()
            .expect("stat")
            .len;
        let mid_offset =
            WAL_SEGMENT_HEADER_LEN as u64 + (orig_len - WAL_SEGMENT_HEADER_LEN as u64) / 2;
        {
            let f = fs.open(&wal1_path, Open::RW).expect("rw");
            let mut byte = [0u8; 1];
            read_exact_at(&f, &mut byte, mid_offset).expect("r");
            byte[0] ^= 0x04;
            write_all_at(&f, &byte, mid_offset).expect("w");
            f.sync_all().expect("s");
        }

        let err = match PersistentTabletPool::open(fs.clone(), "/s1_case1", Arc::clone(&clock), cfg)
        {
            Ok(_) => panic!("expected CorruptFormat on closed non-tail WAL bit flip"),
            Err(e) => e,
        };
        assert!(
            matches!(err, ContractError::CorruptFormat(_)),
            "expected CorruptFormat, got {err:?}"
        );
        // Must NOT silently truncate `wal-1` on failure!
        let after_len = fs
            .open(&wal1_path, Open::READ)
            .expect("open")
            .metadata()
            .expect("stat")
            .len;
        assert_eq!(after_len, orig_len);
    }

    // --- Case ② & Case ④: Tail segment bit-flip at `<= manifest_node_lsn` FAILS CLOSED,
    //     whereas unconfirmed tail tear at `> manifest_node_lsn` HEALS CLEANLY! ---
    {
        let fs = CrashFs::new();
        let mut pool = PersistentTabletPool::open(fs.clone(), "/s1_case2", Arc::clone(&clock), cfg)
            .expect("open");
        let r1 = SlotRange::new(0, 127).expect("r1");
        let r2 = SlotRange::new(128, 255).expect("r2");
        pool.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            TabletId(1),
            r1,
            Epoch(1),
            TabletRole::Primary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(1), r1, Epoch(1)),
        ))
        .expect("reg t1");

        let (def1, _) = pool
            .allocate_series(
                TabletId(1),
                ScopeId(2),
                SlotId(1),
                vec![CanonicalLabel::new("__name__", "c2_m").expect("l")],
                OriginSeq::ZERO,
            )
            .expect("a1");
        for seq_i in 1..=2u64 {
            assert!(pool
                .submit_node_write_batch(NodeWriteBatch {
                    sub_batches: vec![TabletWriteSubBatch {
                        tablet_id: TabletId(1),
                        epoch: Epoch(1),
                        scope_id: ScopeId(2),
                        sub_batch_id: SubBatchId(u128::from(seq_i)),
                        payload_sha256: [seq_i as u8; 32],
                        series_defs: if seq_i == 1 {
                            vec![def1.clone()]
                        } else {
                            Vec::new()
                        },
                        samples: vec![(
                            def1.series_id,
                            (seq_i * 1_000) as i64,
                            SampleValue::Float(seq_i as f64),
                        )],
                        exemplars: Vec::new(),
                    }],
                })
                .results[0]
                .is_ok());
        }
        pool.advance_committed_seq(TabletId(1), Epoch(1), TabletSeq(2))
            .expect("commit 2");

        // Registering T2 writes `MANIFEST` with `manifest_node_lsn == 3` (`lsn 1, 2` writes + `lsn 3` commit)
        // while `T1` has `checkpoint_cut_seq == 0, durable_seq == 2`.
        pool.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            TabletId(2),
            r2,
            Epoch(1),
            TabletRole::Primary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(2), r2, Epoch(1)),
        ))
        .expect("reg t2 persists MANIFEST with manifest_node_lsn=3");

        let wal1_path = Path::new("/s1_case2").join(wal_segment_filename(1));
        let pre_post_len = fs
            .open(&wal1_path, Open::READ)
            .expect("o")
            .metadata()
            .expect("m")
            .len;

        // Append one post-MANIFEST write (`lsn = 4 > manifest_node_lsn(3)`).
        assert!(pool
            .submit_node_write_batch(NodeWriteBatch {
                sub_batches: vec![TabletWriteSubBatch {
                    tablet_id: TabletId(1),
                    epoch: Epoch(1),
                    scope_id: ScopeId(2),
                    sub_batch_id: SubBatchId(3),
                    payload_sha256: [3; 32],
                    series_defs: Vec::new(),
                    samples: vec![(def1.series_id, 3_000, SampleValue::Float(3.0))],
                    exemplars: Vec::new(),
                }],
            })
            .results[0]
            .is_ok());
        drop(pool);

        // Case ②: Flip 1 bit inside frame `lsn = 1` (`<= manifest_node_lsn`) on cloned image -> CorruptFormat!
        {
            let bad_fs = fs.crash_image().recover();
            let f = bad_fs.open(&wal1_path, Open::RW).expect("rw");
            let flip_pos = WAL_SEGMENT_HEADER_LEN as u64 + 20;
            assert!(flip_pos < pre_post_len);
            let mut b = [0u8; 1];
            read_exact_at(&f, &mut b, flip_pos).expect("r");
            b[0] ^= 0x80;
            write_all_at(&f, &b, flip_pos).expect("w");
            f.sync_all().expect("s");

            let err = match PersistentTabletPool::open(bad_fs, "/s1_case2", Arc::clone(&clock), cfg)
            {
                Ok(_) => panic!("expected CorruptFormat on <= manifest_node_lsn bit flip"),
                Err(e) => e,
            };
            assert!(
                matches!(err, ContractError::CorruptFormat(_)),
                "expected CorruptFormat, got {err:?}"
            );
        }

        // Case ④: Flip 1 bit inside the unconfirmed tail frame `lsn = 4` (`> manifest_node_lsn`) -> HEALS!
        {
            let heal_fs = fs.crash_image().recover();
            let f = heal_fs.open(&wal1_path, Open::RW).expect("rw");
            let flip_pos = pre_post_len + 12;
            let mut b = [0u8; 1];
            read_exact_at(&f, &mut b, flip_pos).expect("r");
            b[0] ^= 0x40;
            write_all_at(&f, &b, flip_pos).expect("w");
            f.sync_all().expect("s");

            let healed_pool =
                PersistentTabletPool::open(heal_fs.clone(), "/s1_case2", Arc::clone(&clock), cfg)
                    .expect("unconfirmed > manifest_node_lsn torn tail must heal cleanly");
            assert_eq!(
                healed_pool
                    .tablet_fence_state(TabletId(1))
                    .expect("f")
                    .durable_seq,
                TabletSeq(2)
            );
            let healed_len = heal_fs
                .open(&wal1_path, Open::READ)
                .expect("o")
                .metadata()
                .expect("m")
                .len;
            assert_eq!(healed_len, pre_post_len);
        }

        // --- Case ③a: Missing WAL segment when `manifest.durable_seq > checkpoint_cut_seq` ---
        {
            let missing_fs = fs.crash_image().recover();
            missing_fs.unlink(&wal1_path).expect("unlink wal-1");
            missing_fs.sync_dir(Path::new("/s1_case2")).expect("sync");

            let err = match PersistentTabletPool::open(
                missing_fs,
                "/s1_case2",
                Arc::clone(&clock),
                cfg,
            ) {
                Ok(_) => panic!("expected CorruptFormat when WAL segment is missing"),
                Err(e) => e,
            };
            assert!(
                matches!(err, ContractError::CorruptFormat(_)),
                "expected CorruptFormat, got {err:?}"
            );
        }

        // --- Case ③b: WAL segment truncated at clean frame boundary before `manifest.durable_seq` ---
        {
            let trunc_fs = fs.crash_image().recover();
            // Scan `wal-1` to find exact byte boundary after frame #1 (`seq = 1 < durable_seq(2)`)!
            let SegmentScanOutcome::Valid { records, .. } =
                scan_wal_segment(&trunc_fs, &wal1_path).expect("scan")
            else {
                panic!("expected valid wal-1");
            };
            assert!(records.len() >= 2);
            // Re-encode just header + frame #1 so there is NO torn frame, only clean truncation!
            let mut truncated_bytes = Vec::new();
            let seg_hdr = TabletWalSegmentHeader {
                segment_seq: 1,
                first_node_lsn: 1,
                format_version: TabletWalSegmentHeader::CURRENT_VERSION,
            };
            truncated_bytes.extend_from_slice(&seg_hdr.encode());
            let r0 = &records[0];
            let (h0, body0) = r0
                .payload
                .encode_with_lsn(
                    r0.node_lsn,
                    r0.header.tablet_id,
                    r0.header.epoch,
                    r0.header.tablet_seq,
                    r0.header.scope_id,
                )
                .expect("enc");
            h0.encode_frame(&body0, &mut truncated_bytes)
                .expect("frame");

            let f = trunc_fs.open(&wal1_path, Open::RW).expect("rw");
            f.set_len(0).expect("clear");
            write_all_at(&f, &truncated_bytes, 0).expect("write");
            f.sync_all().expect("sync");

            let err =
                match PersistentTabletPool::open(trunc_fs, "/s1_case2", Arc::clone(&clock), cfg) {
                    Ok(_) => {
                        panic!("expected CorruptFormat on clean frame-boundary WAL truncation")
                    }
                    Err(e) => e,
                };
            assert!(
                matches!(err, ContractError::CorruptFormat(_)),
                "expected CorruptFormat, got {err:?}"
            );
        }
    }

    // --- Case ③c: Sequence gap `first_wal_seq > checkpoint_cut_seq + 1` fails closed with `CorruptFormat` ---
    {
        let fs = CrashFs::new();
        let mut pool =
            PersistentTabletPool::open(fs.clone(), "/s1_case3c", Arc::clone(&clock), cfg)
                .expect("open");
        let r1 = SlotRange::new(0, 127).expect("r1");
        pool.register_tablet(TabletRegistration::standard(
            ScopeGroupId::SHARED,
            TabletId(1),
            r1,
            Epoch(1),
            TabletRole::Primary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(1), r1, Epoch(1)),
        ))
        .expect("reg");
        drop(pool);

        // `checkpoint_cut_seq == 0`, so next expected WAL `tablet_seq` is `1`.
        // Forge a valid CRC-verified WAL frame at `node_lsn = 1` with `tablet_seq = 2` (`> cut + 1`)!
        let wal1_path = Path::new("/s1_case3c").join(wal_segment_filename(1));
        let mut forged = Vec::new();
        let seg_hdr = TabletWalSegmentHeader {
            segment_seq: 1,
            first_node_lsn: 1,
            format_version: TabletWalSegmentHeader::CURRENT_VERSION,
        };
        forged.extend_from_slice(&seg_hdr.encode());
        let payload = WalRecordPayload::PrimaryWrite {
            recorded_at: hourwing_tablet_contract::MonoMillis(4_000_000),
            sub_batch_id: SubBatchId(77),
            payload_sha256: [0x77; 32],
            series_defs: Vec::new(),
            samples: Vec::new(),
            exemplars: Vec::new(),
        };
        let (hdr, body) = payload
            .encode_with_lsn(1, TabletId(1), Epoch(1), TabletSeq(2), ScopeId(2))
            .expect("enc");
        hdr.encode_frame(&body, &mut forged).expect("frame");

        let f = fs.open(&wal1_path, Open::RW).expect("rw");
        f.set_len(0).expect("clear");
        write_all_at(&f, &forged, 0).expect("w");
        f.sync_all().expect("s");

        let err = match PersistentTabletPool::open(fs, "/s1_case3c", Arc::clone(&clock), cfg) {
            Ok(_) => panic!("expected CorruptFormat on first_wal_seq > checkpoint_cut_seq + 1"),
            Err(e) => e,
        };
        assert!(
            matches!(err, ContractError::CorruptFormat(_)),
            "expected CorruptFormat, got {err:?}"
        );
    }
}
