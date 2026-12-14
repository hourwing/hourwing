// SPDX-License-Identifier: Apache-2.0
//! Lossless RW2 `start_timestamp_ms` propagation tests across `MemTabletEngine` and
//! `PersistentTabletPool`:
//! - Dual-backend equivalence for mixed negative/zero/positive `start_timestamp_ms` on float and
//!   native/custom-bucket histogram samples, plus LWW overwrite at identical `timestamp_ms`;
//! - End-to-end Primary -> `TabletReplicateFrame` Secondary replication -> `CrashFs` power-loss
//!   WAL reopen -> L0 checkpoint (`HWTBL0P1`) -> L1 split (`HWPART01`) -> L1 union compaction ->
//!   Learner `export_logical_slice` / `install_logical_slice` (including `content_sha256` tamper
//!   detection on `start_timestamp_ms`);
//! - Strict rejection of mismatched `start_timestamps` lengths with zero partial tablet mutation.

use hourwing_faultfs::CrashFs;
use hourwing_tablet_contract::{
    CanonicalLabel, CommittedReadView, CompactionPolicy, ContractError, CoverageManifest, Epoch,
    Histogram, HistogramCounts, LogicalSliceSelector, MemTabletEngine, NodeId, NodeReplicateBatch,
    NodeWriteBatch, OriginSeq, ReadWatermark, ResetHint, RetryLedgerConfig, SampleValue,
    ScopeGroupId, ScopeId, ScopeTier, SeqRange, SeriesDef, SimClock, SimStepEngine, SlotId,
    SlotRange, Span, SubBatchId, TabletId, TabletRegistration, TabletReplicateFrame, TabletRole,
    TabletSeq, TabletStorageEngine, TabletWriteSubBatch, TimeRange, TimedSample,
};
use hourwing_tablet_store::{CompactionExecution, PersistentTabletPool, TabletPoolConfig};
use std::sync::Arc;

fn sample_exponential_histogram(sum: f64, count: u64, delta: i64) -> SampleValue {
    SampleValue::Histogram(Arc::new(Histogram {
        schema: 2,
        zero_threshold: 0.001,
        sum,
        reset_hint: ResetHint::No,
        positive_spans: vec![Span {
            offset: -1,
            length: 2,
        }],
        negative_spans: Vec::new(),
        custom_values: Vec::new(),
        counts: HistogramCounts::Integer {
            count,
            zero_count: 1,
            positive_deltas: vec![delta, 1],
            negative_deltas: Vec::new(),
        },
    }))
}

fn sample_custom_bucket_histogram(sum: f64, c0: f64, c1: f64, c2: f64) -> SampleValue {
    SampleValue::Histogram(Arc::new(Histogram {
        schema: -53,
        zero_threshold: 0.0,
        sum,
        reset_hint: ResetHint::Yes,
        positive_spans: vec![Span {
            offset: 0,
            length: 3,
        }],
        negative_spans: Vec::new(),
        custom_values: vec![0.25, 1.0, 5.0],
        counts: HistogramCounts::Float {
            count: c0 + c1 + c2,
            zero_count: 0.0,
            positive_counts: vec![c0, c1, c2],
            negative_counts: Vec::new(),
        },
    }))
}

fn assert_dual_views_identical<C: hourwing_tablet_contract::Clock>(
    mem: &MemTabletEngine<C>,
    disk: &PersistentTabletPool<CrashFs, C>,
    tablet_id: TabletId,
    scope_id: ScopeId,
    wm: ReadWatermark,
    range: TimeRange,
) -> Vec<(SeriesDef, Vec<TimedSample>)> {
    let mv = mem
        .open_read_view(tablet_id, scope_id, wm)
        .expect("mem read view");
    let dv = disk
        .open_read_view(tablet_id, scope_id, wm)
        .expect("disk read view");
    assert_eq!(mv.visible_series(), dv.visible_series());

    let mut out = Vec::new();
    for def in mv.visible_series() {
        let m_rows = mv
            .query_series_samples(def.series_id, range)
            .expect("mem series samples");
        let d_rows = dv
            .query_series_samples(def.series_id, range)
            .expect("disk series samples");
        assert_eq!(
            m_rows, d_rows,
            "MemTabletEngine vs PersistentTabletPool mismatch on series {:?}",
            def.series_id
        );
        out.push((def, d_rows));
    }
    out
}

#[test]
fn dual_backend_mixed_start_timestamps_on_floats_and_custom_histograms_with_lww_overwrite() {
    let clock = Arc::new(SimClock::new(10_000_000));
    let mut mem =
        MemTabletEngine::new(Arc::clone(&clock), RetryLedgerConfig::default()).expect("mem");
    let fs = CrashFs::new();
    let cfg = TabletPoolConfig::default();
    let mut disk =
        PersistentTabletPool::open(fs.clone(), "/starts_eq", Arc::clone(&clock), cfg).expect("d");

    let sr = SlotRange::new(0, 127).expect("sr");
    let reg = TabletRegistration::standard(
        ScopeGroupId::SHARED,
        TabletId(1),
        sr,
        Epoch(1),
        TabletRole::Primary,
        CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(1), sr, Epoch(1)),
    );
    mem.register_tablet(reg.clone()).expect("mr");
    disk.register_tablet(reg).expect("dr");

    // Allocate 3 series in ScopeId(2):
    // 1) `f_def`: float counter with mixed `[-500, 0, 40, 123_456]` + intra-batch and cross-batch LWW!
    // 2) `h_def`: mixed native exponential + custom-bucket float histograms with `[-11, 0, 40, 1_700_000_000_000]`!
    // 3) `z_def`: gauge with empty `starts = vec![]` (all `start_timestamp_ms = 0`) in the same multi-sub-batch!
    let mut alloc_both = |name: &str, slot: u16| -> SeriesDef {
        let labels = vec![CanonicalLabel::new("__name__", name).expect("lbl")];
        let (m_def, _) = mem
            .allocate_series(
                TabletId(1),
                ScopeId(2),
                SlotId(slot),
                labels.clone(),
                OriginSeq::ZERO,
            )
            .expect("ma");
        let (d_def, _) = disk
            .allocate_series(
                TabletId(1),
                ScopeId(2),
                SlotId(slot),
                labels,
                OriginSeq::ZERO,
            )
            .expect("da");
        assert_eq!(m_def, d_def);
        m_def
    };

    let f_def = alloc_both("http_requests_total", 1);
    let h_def = alloc_both("rpc_duration_seconds", 2);
    let z_def = alloc_both("cpu_temp_celsius", 3);

    // Batch 1:
    // - Sub-batch 0 (`f_def` + `h_def`): includes intra-batch LWW at `ts = 2_000` (`start = 40` -> `start = -500`)!
    // - Sub-batch 1 (`z_def`): passes empty `vec![]` in `start_timestamps_per_sub[1]` -> all `0`!
    let batch1 = NodeWriteBatch {
        sub_batches: vec![
            TabletWriteSubBatch {
                tablet_id: TabletId(1),
                epoch: Epoch(1),
                scope_id: ScopeId(2),
                sub_batch_id: SubBatchId(101),
                payload_sha256: [0x11; 32],
                series_defs: vec![f_def.clone(), h_def.clone()],
                samples: vec![
                    (f_def.series_id, 1_000, SampleValue::Float(10.0)),
                    (f_def.series_id, 2_000, SampleValue::Float(20.0)),
                    // Intra-batch higher ordinal at identical `timestamp_ms = 2_000` with different `start_timestamp_ms`!
                    (f_def.series_id, 2_000, SampleValue::Float(25.0)),
                    (f_def.series_id, 3_000, SampleValue::Float(30.0)),
                    (f_def.series_id, 4_000, SampleValue::Float(40.0)),
                    (
                        h_def.series_id,
                        1_000,
                        sample_exponential_histogram(12.5, 4, 2),
                    ),
                    (
                        h_def.series_id,
                        2_000,
                        sample_custom_bucket_histogram(9.25, 1.0, 2.0, 0.5),
                    ),
                    (
                        h_def.series_id,
                        3_000,
                        sample_custom_bucket_histogram(18.5, 2.0, 3.0, 1.5),
                    ),
                ],
                exemplars: Vec::new(),
            },
            TabletWriteSubBatch {
                tablet_id: TabletId(1),
                epoch: Epoch(1),
                scope_id: ScopeId(2),
                sub_batch_id: SubBatchId(102),
                payload_sha256: [0x12; 32],
                series_defs: vec![z_def.clone()],
                samples: vec![
                    (z_def.series_id, 1_000, SampleValue::Float(55.5)),
                    (z_def.series_id, 2_000, SampleValue::Float(-0.0)),
                ],
                exemplars: Vec::new(),
            },
        ],
    };
    let starts1 = vec![
        vec![
            -500,
            40,
            -500, // overwrites 40 at ts=2_000
            0,
            123_456,
            -11,
            0,
            1_700_000_000_000,
        ],
        Vec::new(), // empty inner slice -> all 0
    ];

    let m_out1 = mem.submit_node_write_batch_with_starts(batch1.clone(), &starts1);
    let d_out1 = disk.submit_node_write_batch_with_starts(batch1, &starts1);
    assert_eq!(m_out1, d_out1);
    assert_eq!(d_out1.wal_sync_ops, 1);

    mem.advance_committed_seq(TabletId(1), Epoch(1), TabletSeq(2))
        .expect("mc1");
    disk.advance_committed_seq(TabletId(1), Epoch(1), TabletSeq(2))
        .expect("dc1");

    let full_range = TimeRange::inclusive(0, 10_000).expect("tr");
    let wm1 = ReadWatermark::new(Epoch(1), TabletSeq(2));

    // 1) Verify staging read view equivalence & exact `start_timestamp_ms`.
    let staged_res =
        assert_dual_views_identical(&mem, &disk, TabletId(1), ScopeId(2), wm1, full_range);
    assert_eq!(staged_res.len(), 3);

    // 2) Reopen `PersistentTabletPool` from CrashFs BEFORE L0 checkpoint -> verifies `HWTBWAL1` WAL roundtrip!
    let fs_reopen = fs.crash_image().recover();
    let mut disk =
        PersistentTabletPool::open(fs_reopen.clone(), "/starts_eq", Arc::clone(&clock), cfg)
            .expect("reopen from WAL");
    assert_dual_views_identical(&mem, &disk, TabletId(1), ScopeId(2), wm1, full_range);

    // 3) Seal + Checkpoint L0 (`HWTBL0P1`) -> Split L0 to L1 (`HWPART01`)!
    mem.sim_step_seal_head(None).expect("m seal");
    disk.sim_step_seal_head(None).expect("d seal");
    let m_l0 = mem.sim_step_checkpoint_l0().expect("m cp");
    let d_l0 = disk.sim_step_checkpoint_l0().expect("d cp");
    assert_dual_views_identical(&mem, &disk, TabletId(1), ScopeId(2), wm1, full_range);

    // Also verify `query_scope_window_with_quota` on L0 preserves `start_timestamp_ms`!
    let l0_win = disk
        .query_scope_window_with_quota(TabletId(1), ScopeId(2), wm1, full_range, 100)
        .expect("l0 window");
    let f_l0 = &l0_win.series_samples[&f_def.series_id];
    assert_eq!(
        f_l0.iter()
            .map(|s| (s.timestamp_ms, s.start_timestamp_ms))
            .collect::<Vec<_>>(),
        vec![(1_000, -500), (2_000, -500), (3_000, 0), (4_000, 123_456),]
    );

    mem.sim_step_compact_l0_to_l1(m_l0[0].part_id)
        .expect("m split");
    disk.sim_step_compact_l0_to_l1(d_l0[0].part_id)
        .expect("d split");
    assert_dual_views_identical(&mem, &disk, TabletId(1), ScopeId(2), wm1, full_range);

    // 4) Batch 2: Cross-part LWW overwrite at `ts = 1_000` (`start = -500` -> `start = 40`),
    //    `ts = 4_000` (`start = 123_456` -> `start = 0`), and histogram `ts = 2_000` (`start = 0` -> `start = 40`)!
    let batch2 = NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TabletId(1),
            epoch: Epoch(1),
            scope_id: ScopeId(2),
            sub_batch_id: SubBatchId(201),
            payload_sha256: [0x21; 32],
            series_defs: Vec::new(),
            samples: vec![
                (f_def.series_id, 1_000, SampleValue::Float(11.0)),
                (f_def.series_id, 4_000, SampleValue::Float(44.0)),
                (
                    h_def.series_id,
                    2_000,
                    sample_custom_bucket_histogram(30.0, 5.0, 6.0, 2.0),
                ),
            ],
            exemplars: Vec::new(),
        }],
    };
    let starts2 = vec![vec![40, 0, 40]];
    assert_eq!(
        mem.submit_node_write_batch_with_starts(batch2.clone(), &starts2),
        disk.submit_node_write_batch_with_starts(batch2, &starts2),
    );
    mem.advance_committed_seq(TabletId(1), Epoch(1), TabletSeq(3))
        .expect("mc2");
    disk.advance_committed_seq(TabletId(1), Epoch(1), TabletSeq(3))
        .expect("dc2");

    let wm2 = ReadWatermark::new(Epoch(1), TabletSeq(3));
    assert_dual_views_identical(&mem, &disk, TabletId(1), ScopeId(2), wm2, full_range);

    // Checkpoint Batch 2 -> Split to L1 -> Execute L1+ Union Merge (`compact_l1_parts`)!
    for l0 in mem.sim_step_checkpoint_l0().expect("m cp2") {
        mem.sim_step_compact_l0_to_l1(l0.part_id).expect("m s2");
    }
    for l0 in disk.sim_step_checkpoint_l0().expect("d cp2") {
        disk.sim_step_compact_l0_to_l1(l0.part_id).expect("d s2");
    }
    let l1_ids: Vec<u64> = disk
        .l1_parts(TabletId(1))
        .expect("l1")
        .into_iter()
        .map(|m| m.part_id)
        .collect();
    assert_eq!(l1_ids.len(), 2);

    let merge_policy = CompactionPolicy {
        tier: ScopeTier::Small,
        s_max: 1_000,
        a_max_bps: 30_000,
        samples_max: 100_000,
        t_max_ms: 86_400_000,
    };
    let exec = disk
        .compact_l1_parts(TabletId(1), &l1_ids, 3, merge_policy)
        .expect("L1 union merge");
    assert!(matches!(exec, CompactionExecution::Merged { .. }));

    let merged_rows =
        assert_dual_views_identical(&mem, &disk, TabletId(1), ScopeId(2), wm2, full_range);
    let f_final = &merged_rows
        .iter()
        .find(|(d, _)| d.series_id == f_def.series_id)
        .expect("f_def")
        .1;
    assert_eq!(
        f_final
            .iter()
            .map(|s| (s.timestamp_ms, s.start_timestamp_ms, s.value.clone()))
            .collect::<Vec<_>>(),
        vec![
            (1_000, 40, SampleValue::Float(11.0)),
            (2_000, -500, SampleValue::Float(25.0)),
            (3_000, 0, SampleValue::Float(30.0)),
            (4_000, 0, SampleValue::Float(44.0)),
        ]
    );

    let h_final = &merged_rows
        .iter()
        .find(|(d, _)| d.series_id == h_def.series_id)
        .expect("h_def")
        .1;
    assert_eq!(
        h_final
            .iter()
            .map(|s| (s.timestamp_ms, s.start_timestamp_ms))
            .collect::<Vec<_>>(),
        vec![(1_000, -11), (2_000, 40), (3_000, 1_700_000_000_000)]
    );
    assert_eq!(
        h_final[1].value,
        sample_custom_bucket_histogram(30.0, 5.0, 6.0, 2.0)
    );

    let z_final = &merged_rows
        .iter()
        .find(|(d, _)| d.series_id == z_def.series_id)
        .expect("z_def")
        .1;
    assert!(z_final.iter().all(|s| s.start_timestamp_ms == 0));
    assert_eq!(
        match z_final[1].value {
            SampleValue::Float(v) => v.to_bits(),
            _ => panic!("expected float"),
        },
        (-0.0f64).to_bits()
    );
}

#[test]
fn primary_to_secondary_replication_crashfs_compaction_and_learner_slice_transfer_preserve_start_timestamps(
) {
    let clock = Arc::new(SimClock::new(20_000_000));
    let cfg = TabletPoolConfig::default();
    let sr = SlotRange::new(0, 127).expect("sr");

    // Set up Primary (`Mem` + `Disk`), Secondary (`Mem` + `Disk`), and Learner (`Mem` + `Disk`).
    let mut mem_pri =
        MemTabletEngine::new(Arc::clone(&clock), RetryLedgerConfig::default()).expect("mp");
    let fs_pri = CrashFs::new();
    let mut disk_pri =
        PersistentTabletPool::open(fs_pri.clone(), "/pri", Arc::clone(&clock), cfg).expect("dp");

    let mut mem_sec =
        MemTabletEngine::new(Arc::clone(&clock), RetryLedgerConfig::default()).expect("ms");
    let fs_sec = CrashFs::new();
    let mut disk_sec =
        PersistentTabletPool::open(fs_sec.clone(), "/sec", Arc::clone(&clock), cfg).expect("ds");

    let reg_pri = TabletRegistration::standard(
        ScopeGroupId::SHARED,
        TabletId(7),
        sr,
        Epoch(2),
        TabletRole::Primary,
        CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(7), sr, Epoch(2)),
    );
    let reg_sec = TabletRegistration::standard(
        ScopeGroupId::SHARED,
        TabletId(7),
        sr,
        Epoch(2),
        TabletRole::Secondary,
        CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(7), sr, Epoch(2)),
    );
    mem_pri.register_tablet(reg_pri.clone()).expect("mpr");
    disk_pri.register_tablet(reg_pri).expect("dpr");
    mem_sec.register_tablet(reg_sec.clone()).expect("msr");
    disk_sec.register_tablet(reg_sec).expect("dsr");

    let (f_def, _) = disk_pri
        .allocate_series(
            TabletId(7),
            ScopeId(5),
            SlotId(10),
            vec![CanonicalLabel::new("__name__", "ingest_bytes_total").expect("l")],
            OriginSeq::ZERO,
        )
        .expect("da1");
    let _ = mem_pri
        .allocate_series(
            TabletId(7),
            ScopeId(5),
            SlotId(10),
            vec![CanonicalLabel::new("__name__", "ingest_bytes_total").expect("l")],
            OriginSeq::ZERO,
        )
        .expect("ma1");

    let (h_def, _) = disk_pri
        .allocate_series(
            TabletId(7),
            ScopeId(5),
            SlotId(11),
            vec![CanonicalLabel::new("__name__", "latency_hist").expect("l")],
            OriginSeq::ZERO,
        )
        .expect("da2");
    let _ = mem_pri
        .allocate_series(
            TabletId(7),
            ScopeId(5),
            SlotId(11),
            vec![CanonicalLabel::new("__name__", "latency_hist").expect("l")],
            OriginSeq::ZERO,
        )
        .expect("ma2");

    // Step 1: Primary write #1 with `[-11, 0, 40, 1_700_000_000_000]`.
    let sub1 = TabletWriteSubBatch {
        tablet_id: TabletId(7),
        epoch: Epoch(2),
        scope_id: ScopeId(5),
        sub_batch_id: SubBatchId(7001),
        payload_sha256: [0x71; 32],
        series_defs: vec![f_def.clone(), h_def.clone()],
        samples: vec![
            (f_def.series_id, 10_000, SampleValue::Float(100.0)),
            (f_def.series_id, 20_000, SampleValue::Float(200.0)),
            (
                h_def.series_id,
                10_000,
                sample_custom_bucket_histogram(4.5, 1.0, 1.0, 1.0),
            ),
            (
                h_def.series_id,
                20_000,
                sample_exponential_histogram(99.0, 10, 5),
            ),
        ],
        exemplars: Vec::new(),
    };
    let starts1 = vec![vec![-11, 0, 40, 1_700_000_000_000]];
    let ack1 = disk_pri
        .submit_node_write_batch_with_starts(
            NodeWriteBatch {
                sub_batches: vec![sub1.clone()],
            },
            &starts1,
        )
        .results
        .remove(0)
        .expect("pri write 1");
    mem_pri
        .submit_node_write_batch_with_starts(
            NodeWriteBatch {
                sub_batches: vec![sub1],
            },
            &starts1,
        )
        .results
        .remove(0)
        .expect("mem pri write 1");
    assert_eq!(ack1.receipt.tablet_seq, TabletSeq(1));

    // Commit on Primary so we can read exact stamped `SeriesDef` (with `first_origin`) and `TimedSample`s,
    // then replicate `TabletReplicateFrame` #1 to Secondary!
    disk_pri
        .advance_committed_seq(TabletId(7), Epoch(2), TabletSeq(1))
        .expect("dp c1");
    mem_pri
        .advance_committed_seq(TabletId(7), Epoch(2), TabletSeq(1))
        .expect("mp c1");

    let full_tr = TimeRange::inclusive(0, 100_000).expect("tr");
    let pri_v1 = disk_pri
        .open_read_view(
            TabletId(7),
            ScopeId(5),
            ReadWatermark::new(Epoch(2), TabletSeq(1)),
        )
        .expect("pri v1");
    let stamped_defs = pri_v1.visible_series();
    let mut rep_samples_1 = pri_v1
        .query_series_samples(f_def.series_id, full_tr)
        .expect("f1");
    rep_samples_1.extend(
        pri_v1
            .query_series_samples(h_def.series_id, full_tr)
            .expect("h1"),
    );

    let frame1 = TabletReplicateFrame {
        tablet_id: TabletId(7),
        epoch: Epoch(2),
        scope_id: ScopeId(5),
        tablet_seq: TabletSeq(1),
        sub_batch_id: SubBatchId(7001),
        payload_sha256: [0x71; 32],
        piggybacked_committed_seq: TabletSeq(1),
        inline_series_defs: stamped_defs,
        samples: rep_samples_1,
        exemplars: Vec::new(),
    };
    mem_sec
        .apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![frame1.clone()],
        })
        .results[0]
        .as_ref()
        .expect("ms rep 1");
    disk_sec
        .apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![frame1],
        })
        .results[0]
        .as_ref()
        .expect("ds rep 1");

    // Step 2: Simulate `CrashFs` power loss on Secondary BEFORE checkpoint -> WAL replay must preserve starts!
    drop(disk_sec);
    let fs_sec = fs_sec.crash_image().recover();
    let mut disk_sec = PersistentTabletPool::open(fs_sec.clone(), "/sec", Arc::clone(&clock), cfg)
        .expect("reopen sec after power loss #1");
    assert_dual_views_identical(
        &mem_sec,
        &disk_sec,
        TabletId(7),
        ScopeId(5),
        ReadWatermark::new(Epoch(2), TabletSeq(1)),
        full_tr,
    );

    // Checkpoint L0 -> Split L1 on Secondary (#1).
    for l0 in mem_sec.sim_step_checkpoint_l0().expect("ms cp1") {
        mem_sec
            .sim_step_compact_l0_to_l1(l0.part_id)
            .expect("ms s1");
    }
    for l0 in disk_sec.sim_step_checkpoint_l0().expect("ds cp1") {
        disk_sec
            .sim_step_compact_l0_to_l1(l0.part_id)
            .expect("ds s1");
    }

    // Step 3: Primary write #2 overwriting `f_def @ 20_000` (`start: 0 -> 123_456`) and adding `30_000` (`start: -500`),
    // replicate to Secondary -> checkpoint -> split L1 -> L1 union merge!
    let sub2 = TabletWriteSubBatch {
        tablet_id: TabletId(7),
        epoch: Epoch(2),
        scope_id: ScopeId(5),
        sub_batch_id: SubBatchId(7002),
        payload_sha256: [0x72; 32],
        series_defs: Vec::new(),
        samples: vec![
            (f_def.series_id, 20_000, SampleValue::Float(250.0)),
            (f_def.series_id, 30_000, SampleValue::Float(300.0)),
        ],
        exemplars: Vec::new(),
    };
    let starts2 = vec![vec![123_456, -500]];
    disk_pri
        .submit_node_write_batch_with_starts(
            NodeWriteBatch {
                sub_batches: vec![sub2.clone()],
            },
            &starts2,
        )
        .results[0]
        .as_ref()
        .expect("dp w2");
    mem_pri
        .submit_node_write_batch_with_starts(
            NodeWriteBatch {
                sub_batches: vec![sub2],
            },
            &starts2,
        )
        .results[0]
        .as_ref()
        .expect("mp w2");
    disk_pri
        .advance_committed_seq(TabletId(7), Epoch(2), TabletSeq(2))
        .expect("dp c2");
    mem_pri
        .advance_committed_seq(TabletId(7), Epoch(2), TabletSeq(2))
        .expect("mp c2");

    let rep_samples_2 = vec![
        TimedSample {
            series_id: f_def.series_id,
            timestamp_ms: 20_000,
            start_timestamp_ms: 123_456,
            value: SampleValue::Float(250.0),
            origin: OriginSeq::new(Epoch(2), TabletSeq(2), 0),
        },
        TimedSample {
            series_id: f_def.series_id,
            timestamp_ms: 30_000,
            start_timestamp_ms: -500,
            value: SampleValue::Float(300.0),
            origin: OriginSeq::new(Epoch(2), TabletSeq(2), 1),
        },
    ];
    let frame2 = TabletReplicateFrame {
        tablet_id: TabletId(7),
        epoch: Epoch(2),
        scope_id: ScopeId(5),
        tablet_seq: TabletSeq(2),
        sub_batch_id: SubBatchId(7002),
        payload_sha256: [0x72; 32],
        piggybacked_committed_seq: TabletSeq(2),
        inline_series_defs: Vec::new(),
        samples: rep_samples_2,
        exemplars: Vec::new(),
    };
    mem_sec
        .apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![frame2.clone()],
        })
        .results[0]
        .as_ref()
        .expect("ms rep 2");
    disk_sec
        .apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![frame2],
        })
        .results[0]
        .as_ref()
        .expect("ds rep 2");

    for l0 in mem_sec.sim_step_checkpoint_l0().expect("ms cp2") {
        mem_sec
            .sim_step_compact_l0_to_l1(l0.part_id)
            .expect("ms s2");
    }
    for l0 in disk_sec.sim_step_checkpoint_l0().expect("ds cp2") {
        disk_sec
            .sim_step_compact_l0_to_l1(l0.part_id)
            .expect("ds s2");
    }

    let sec_l1_ids: Vec<u64> = disk_sec
        .l1_parts(TabletId(7))
        .expect("sec l1")
        .into_iter()
        .map(|m| m.part_id)
        .collect();
    assert_eq!(sec_l1_ids.len(), 2);
    let merge_exec = disk_sec
        .compact_l1_parts(
            TabletId(7),
            &sec_l1_ids,
            2,
            CompactionPolicy {
                tier: ScopeTier::Small,
                s_max: 1_000,
                a_max_bps: 30_000,
                samples_max: 100_000,
                t_max_ms: 86_400_000,
            },
        )
        .expect("sec L1 merge");
    assert!(matches!(merge_exec, CompactionExecution::Merged { .. }));

    // Step 4: Export `LogicalSlice` from Secondary -> verify `content_sha256` covers `start_timestamp_ms` ->
    // install onto Learner (`Mem` + `Disk`), promote Learner -> Secondary, power-loss reopen, and verify!
    let selector = LogicalSliceSelector {
        scope_group: ScopeGroupId::SHARED,
        tablet_id: TabletId(7),
        slot_range: sr,
        scope_filter: None,
        seq_range: SeqRange::new(TabletSeq(1), TabletSeq(2)).expect("sr"),
        time_range: full_tr,
    };
    let (m_hdr, m_chunks) = mem_sec.export_logical_slice(&selector).expect("m export");
    let (d_hdr, d_chunks) = disk_sec.export_logical_slice(&selector).expect("d export");
    assert_eq!(m_hdr.content_sha256, d_hdr.content_sha256);
    assert_eq!(m_chunks.len(), d_chunks.len());
    for (mc, dc) in m_chunks.iter().zip(d_chunks.iter()) {
        assert_eq!(mc.scope_id, dc.scope_id);
        assert_eq!(mc.series_defs, dc.series_defs);
        assert_eq!(mc.samples, dc.samples);
    }

    let mut mem_learner =
        MemTabletEngine::new(Arc::clone(&clock), RetryLedgerConfig::default()).expect("ml");
    let fs_learner = CrashFs::new();
    let mut disk_learner =
        PersistentTabletPool::open(fs_learner.clone(), "/lrn", Arc::clone(&clock), cfg)
            .expect("dl");
    let lrn_cov = CoverageManifest::new_enrolling_with_backfill(
        ScopeGroupId::SHARED,
        TabletId(7),
        sr,
        Epoch(2),
        selector.seq_range.end_inclusive,
        Some(selector.time_range),
        NodeId(1),
    )
    .expect("enroll bounded snapshot");
    let reg_lrn = TabletRegistration::standard(
        ScopeGroupId::SHARED,
        TabletId(7),
        sr,
        Epoch(2),
        TabletRole::Learner,
        lrn_cov,
    );
    mem_learner.register_tablet(reg_lrn.clone()).expect("mlr");
    disk_learner.register_tablet(reg_lrn).expect("dlr");

    // Tampering with `start_timestamp_ms` by 1ms MUST fail `SliceIntegrityMismatch`!
    let mut tampered = d_chunks.clone();
    tampered[0].samples[0].start_timestamp_ms += 1;
    assert!(matches!(
        disk_learner.install_logical_slice(&d_hdr, &tampered),
        Err(ContractError::SliceIntegrityMismatch(_))
    ));
    assert!(matches!(
        mem_learner.install_logical_slice(&m_hdr, &tampered),
        Err(ContractError::SliceIntegrityMismatch(_))
    ));

    // Install untampered slice -> promote Learner to Secondary -> CrashFs power-loss reopen!
    let m_ms = mem_learner
        .install_logical_slice(&m_hdr, &m_chunks)
        .expect("m install");
    let d_ms = disk_learner
        .install_logical_slice(&d_hdr, &d_chunks)
        .expect("d install");
    assert!(m_ms.fully_caught_up && d_ms.fully_caught_up);

    mem_learner
        .promote_learner_to_secondary(TabletId(7), Epoch(2))
        .expect("m promote");
    disk_learner
        .promote_learner_to_secondary(TabletId(7), Epoch(2))
        .expect("d promote");

    drop(disk_learner);
    let fs_learner = fs_learner.crash_image().recover();
    let disk_learner = PersistentTabletPool::open(fs_learner, "/lrn", Arc::clone(&clock), cfg)
        .expect("reopen learner after power loss");

    let wm2 = ReadWatermark::new(Epoch(2), TabletSeq(2));
    let final_lrn = assert_dual_views_identical(
        &mem_learner,
        &disk_learner,
        TabletId(7),
        ScopeId(5),
        wm2,
        full_tr,
    );
    let lrn_f = &final_lrn
        .iter()
        .find(|(d, _)| d.series_id == f_def.series_id)
        .expect("f")
        .1;
    assert_eq!(
        lrn_f
            .iter()
            .map(|s| (s.timestamp_ms, s.start_timestamp_ms, s.value.clone()))
            .collect::<Vec<_>>(),
        vec![
            (10_000, -11, SampleValue::Float(100.0)),
            (20_000, 123_456, SampleValue::Float(250.0)),
            (30_000, -500, SampleValue::Float(300.0)),
        ]
    );
    let lrn_h = &final_lrn
        .iter()
        .find(|(d, _)| d.series_id == h_def.series_id)
        .expect("h")
        .1;
    assert_eq!(
        lrn_h
            .iter()
            .map(|s| (s.timestamp_ms, s.start_timestamp_ms))
            .collect::<Vec<_>>(),
        vec![(10_000, 40), (20_000, 1_700_000_000_000)]
    );
}

#[test]
fn mismatched_start_timestamps_rejected_with_zero_partial_tablet_mutation() {
    let clock = Arc::new(SimClock::new(30_000_000));
    let mut mem =
        MemTabletEngine::new(Arc::clone(&clock), RetryLedgerConfig::default()).expect("mem");
    let fs = CrashFs::new();
    let cfg = TabletPoolConfig::default();
    let mut disk =
        PersistentTabletPool::open(fs.clone(), "/bad_starts", Arc::clone(&clock), cfg).expect("d");

    let sr = SlotRange::new(0, 127).expect("sr");
    let reg = TabletRegistration::standard(
        ScopeGroupId::SHARED,
        TabletId(1),
        sr,
        Epoch(1),
        TabletRole::Primary,
        CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(1), sr, Epoch(1)),
    );
    mem.register_tablet(reg.clone()).expect("mr");
    disk.register_tablet(reg).expect("dr");

    let s1 = SeriesDef::new(
        ScopeId(2),
        hourwing_tablet_contract::SeriesId::encode(SlotId(1), 1).expect("sid1"),
        vec![CanonicalLabel::new("__name__", "m_one").expect("l")],
        OriginSeq::ZERO,
    )
    .expect("s1");
    let s2 = SeriesDef::new(
        ScopeId(2),
        hourwing_tablet_contract::SeriesId::encode(SlotId(2), 1).expect("sid2"),
        vec![CanonicalLabel::new("__name__", "m_two").expect("l")],
        OriginSeq::ZERO,
    )
    .expect("s2");

    // 1) Outer `start_timestamps_per_sub.len() != batch.sub_batches.len()` -> all sub-batches fail, 0 syncs!
    let outer_mismatch_batch = NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TabletId(1),
            epoch: Epoch(1),
            scope_id: ScopeId(2),
            sub_batch_id: SubBatchId(1),
            payload_sha256: [1; 32],
            series_defs: vec![s1.clone()],
            samples: vec![(s1.series_id, 1_000, SampleValue::Float(1.0))],
            exemplars: Vec::new(),
        }],
    };
    let bad_outer_starts = vec![vec![100], vec![200]];
    let m_outer =
        mem.submit_node_write_batch_with_starts(outer_mismatch_batch.clone(), &bad_outer_starts);
    let d_outer = disk.submit_node_write_batch_with_starts(outer_mismatch_batch, &bad_outer_starts);
    assert_eq!(m_outer, d_outer);
    assert_eq!(d_outer.wal_sync_ops, 0);
    assert!(matches!(
        d_outer.results[0],
        Err(ContractError::InvalidArgument(_))
    ));
    assert_eq!(
        disk.tablet_fence_state(TabletId(1)).expect("f").durable_seq,
        TabletSeq::ZERO
    );

    // 2) Inner sub-batch mismatch (`starts.len() == 1 != samples.len() == 2`, and `starts.len() == 3 != 2`),
    //    carrying `series_defs: vec![s1]` -> MUST NOT mutate `durable_seq`, `directory`, `max_local_by_slot`, or `retry_ledger`!
    for bad_inner in [vec![vec![10]], vec![vec![10, 20, 30]]] {
        let sub = TabletWriteSubBatch {
            tablet_id: TabletId(1),
            epoch: Epoch(1),
            scope_id: ScopeId(2),
            sub_batch_id: SubBatchId(10),
            payload_sha256: [0xaa; 32],
            series_defs: vec![s1.clone()],
            samples: vec![
                (s1.series_id, 1_000, SampleValue::Float(1.0)),
                (s1.series_id, 2_000, SampleValue::Float(2.0)),
            ],
            exemplars: Vec::new(),
        };
        let mo = mem.submit_node_write_batch_with_starts(
            NodeWriteBatch {
                sub_batches: vec![sub.clone()],
            },
            &bad_inner,
        );
        let d_res = disk.submit_node_write_batch_with_starts(
            NodeWriteBatch {
                sub_batches: vec![sub],
            },
            &bad_inner,
        );
        assert_eq!(mo, d_res);
        assert_eq!(d_res.wal_sync_ops, 0);
        assert!(matches!(
            d_res.results[0],
            Err(ContractError::InvalidArgument(_))
        ));
    }

    assert_eq!(
        disk.tablet_fence_state(TabletId(1)).expect("f").durable_seq,
        TabletSeq::ZERO
    );
    assert!(disk
        .tablet_fence_state(TabletId(1))
        .expect("f")
        .max_local_by_slot
        .is_empty());

    // Prove `s1` was NOT partially inserted into `directory` (writing without `series_defs` fails `UnknownSeries`)!
    let probe_unknown = TabletWriteSubBatch {
        tablet_id: TabletId(1),
        epoch: Epoch(1),
        scope_id: ScopeId(2),
        sub_batch_id: SubBatchId(11),
        payload_sha256: [0xbb; 32],
        series_defs: Vec::new(),
        samples: vec![(s1.series_id, 1_000, SampleValue::Float(1.0))],
        exemplars: Vec::new(),
    };
    assert!(matches!(
        mem.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![probe_unknown.clone()],
        })
        .results[0],
        Err(ContractError::UnknownSeriesId { .. })
    ));
    assert!(matches!(
        disk.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![probe_unknown],
        })
        .results[0],
        Err(ContractError::UnknownSeriesId { .. })
    ));

    // 3) Mixed batch: Sub-batch 0 (`s1`, valid `starts = [-500, 40]`, reusing `SubBatchId(10)` to prove retry ledger
    //    was NOT polluted!) + Sub-batch 1 (`s2`, mismatched `starts = [99]` for 2 samples) on the SAME tablet!
    let mixed_batch = NodeWriteBatch {
        sub_batches: vec![
            TabletWriteSubBatch {
                tablet_id: TabletId(1),
                epoch: Epoch(1),
                scope_id: ScopeId(2),
                sub_batch_id: SubBatchId(10),
                payload_sha256: [0xaa; 32],
                series_defs: vec![s1.clone()],
                samples: vec![
                    (s1.series_id, 1_000, SampleValue::Float(1.0)),
                    (s1.series_id, 2_000, SampleValue::Float(2.0)),
                ],
                exemplars: Vec::new(),
            },
            TabletWriteSubBatch {
                tablet_id: TabletId(1),
                epoch: Epoch(1),
                scope_id: ScopeId(2),
                sub_batch_id: SubBatchId(20),
                payload_sha256: [0xcc; 32],
                series_defs: vec![s2.clone()],
                samples: vec![
                    (s2.series_id, 1_000, SampleValue::Float(10.0)),
                    (s2.series_id, 2_000, SampleValue::Float(20.0)),
                ],
                exemplars: Vec::new(),
            },
        ],
    };
    let mixed_starts = vec![vec![-500, 40], vec![99]];
    let m_mixed = mem.submit_node_write_batch_with_starts(mixed_batch.clone(), &mixed_starts);
    let d_mixed = disk.submit_node_write_batch_with_starts(mixed_batch, &mixed_starts);
    assert_eq!(m_mixed, d_mixed);
    assert_eq!(d_mixed.wal_sync_ops, 1);

    let ack0 = d_mixed.results[0].as_ref().expect("sub 0 ok");
    assert!(!ack0.deduplicated_from_ledger);
    assert_eq!(ack0.receipt.tablet_seq, TabletSeq(1));
    assert!(matches!(
        d_mixed.results[1],
        Err(ContractError::InvalidArgument(_))
    ));
    assert_eq!(
        disk.tablet_fence_state(TabletId(1)).expect("f").durable_seq,
        TabletSeq(1)
    );

    // Cold reopen confirms `s1` is durable with `[-500, 40]` while `s2` was never persisted!
    drop(disk);
    let fs_rec = fs.crash_image().recover();
    let mut disk =
        PersistentTabletPool::open(fs_rec, "/bad_starts", Arc::clone(&clock), cfg).expect("reopen");
    mem.advance_committed_seq(TabletId(1), Epoch(1), TabletSeq(1))
        .expect("mc");
    disk.advance_committed_seq(TabletId(1), Epoch(1), TabletSeq(1))
        .expect("dc");

    let rows = assert_dual_views_identical(
        &mem,
        &disk,
        TabletId(1),
        ScopeId(2),
        ReadWatermark::new(Epoch(1), TabletSeq(1)),
        TimeRange::inclusive(0, 5_000).expect("tr"),
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0.series_id, s1.series_id);
    assert_eq!(rows[0].1[0].start_timestamp_ms, -500);
    assert_eq!(rows[0].1[1].start_timestamp_ms, 40);

    // 4) Retrying an already-committed `SubBatchId(10)` with a mismatched `starts` length MUST fail-closed
    //    with `InvalidArgument` rather than returning a `DuplicateHit` receipt!
    let committed_dup_batch = NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TabletId(1),
            epoch: Epoch(1),
            scope_id: ScopeId(2),
            sub_batch_id: SubBatchId(10),
            payload_sha256: [0xaa; 32],
            series_defs: vec![s1.clone()],
            samples: vec![
                (s1.series_id, 1_000, SampleValue::Float(1.0)),
                (s1.series_id, 2_000, SampleValue::Float(2.0)),
            ],
            exemplars: Vec::new(),
        }],
    };
    let bad_retry_starts = vec![vec![-500]]; // 1 start_ts for 2 samples!
    let m_bad_dup =
        mem.submit_node_write_batch_with_starts(committed_dup_batch.clone(), &bad_retry_starts);
    let d_bad_dup =
        disk.submit_node_write_batch_with_starts(committed_dup_batch.clone(), &bad_retry_starts);
    assert_eq!(m_bad_dup, d_bad_dup);
    assert_eq!(d_bad_dup.wal_sync_ops, 0);
    assert!(matches!(
        d_bad_dup.results[0],
        Err(ContractError::InvalidArgument(_))
    ));

    // Whereas retrying `SubBatchId(10)` with a valid `starts` length hits `DuplicateHit` cleanly!
    let good_retry_starts = vec![vec![-500, 40]];
    let m_good_dup =
        mem.submit_node_write_batch_with_starts(committed_dup_batch.clone(), &good_retry_starts);
    let d_good_dup =
        disk.submit_node_write_batch_with_starts(committed_dup_batch, &good_retry_starts);
    assert_eq!(m_good_dup, d_good_dup);
    assert_eq!(d_good_dup.wal_sync_ops, 0);
    assert!(
        d_good_dup.results[0]
            .as_ref()
            .expect("dup ok")
            .deduplicated_from_ledger
    );
}
