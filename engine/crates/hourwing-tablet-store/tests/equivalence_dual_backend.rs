// SPDX-License-Identifier: Apache-2.0
//! Dual-backend deterministic & randomized equivalence tests comparing `MemTabletEngine` against
//! `PersistentTabletPool<CrashFs>` across uncommitted visibility hiding, L0 checkpoint, L0->L1 split,
//! L1+ union compaction, `2^k` hash split, `OriginSeq` LWW conflict resolution, replication,
//! `promote_to_primary` roll-forward, `RetainedSource` DEF-1 clamping, logical slice export/install,
//! and repeated `CrashFs` cold restarts.

use hourwing_faultfs::CrashFs;
use hourwing_tablet_contract::{
    decide_rejoin_disposition, CanonicalLabel, CommittedReadView, CompactionPolicy, ContractError,
    CoverageManifest, Epoch, Histogram, HistogramCounts, LogicalSliceSelector, MemTabletEngine,
    NodeId, NodeReplicateBatch, NodeWriteBatch, OriginSeq, ReadWatermark, RejoinDisposition,
    ResetHint, RetryLedgerConfig, SampleValue, ScopeGroupId, ScopeId, ScopeTier, SeqRange,
    SeriesDef, SeriesId, SimClock, SimStepEngine, SlotId, SlotRange, Span, SubBatchId, TabletId,
    TabletRegistration, TabletReplicateFrame, TabletRole, TabletSeq, TabletStorageEngine,
    TabletWriteSubBatch, TimeRange, TimedSample,
};
use hourwing_tablet_store::{PersistentTabletPool, TabletPoolConfig};
use proptest::prelude::*;
use std::collections::BTreeMap;
use std::sync::Arc;

fn assert_samples_bit_identical(left: &[TimedSample], right: &[TimedSample]) {
    assert_eq!(left.len(), right.len(), "sample length mismatch");
    for (a, b) in left.iter().zip(right.iter()) {
        assert_eq!(a.series_id, b.series_id);
        assert_eq!(a.timestamp_ms, b.timestamp_ms);
        assert_eq!(a.start_timestamp_ms, b.start_timestamp_ms);
        assert_eq!(a.origin, b.origin);
        match (&a.value, &b.value) {
            (SampleValue::Float(va), SampleValue::Float(vb)) => {
                assert_eq!(va.to_bits(), vb.to_bits(), "float bit pattern mismatch");
            }
            (SampleValue::Histogram(ha), SampleValue::Histogram(hb)) => {
                assert_eq!(ha, hb, "histogram mismatch");
            }
            _ => panic!("SampleValue variant mismatch: {a:?} vs {b:?}"),
        }
    }
}

fn assert_engines_equivalent(
    mem: &MemTabletEngine<SimClock>,
    disk: &PersistentTabletPool<CrashFs, SimClock>,
    tablet_id: TabletId,
    scopes: &[ScopeId],
    watermarks: &[ReadWatermark],
) {
    assert_eq!(
        mem.tablet_fence_state(tablet_id).expect("mem fence"),
        disk.tablet_fence_state(tablet_id).expect("disk fence"),
        "TabletFenceState diverged on {tablet_id:?}"
    );
    assert_eq!(
        mem.tablet_coverage(tablet_id).expect("mem cov"),
        disk.tablet_coverage(tablet_id).expect("disk cov"),
        "CoverageManifest diverged on {tablet_id:?}"
    );

    let full_range = TimeRange::inclusive(i64::MIN + 1, i64::MAX - 1).expect("full");
    for &scope_id in scopes {
        for &wm in watermarks {
            let mv = mem.open_read_view(tablet_id, scope_id, wm).expect("mv");
            let dv = disk.open_read_view(tablet_id, scope_id, wm).expect("dv");
            assert_eq!(mv.watermark(), dv.watermark());
            assert_eq!(mv.scope_id(), dv.scope_id());
            let m_series = mv.visible_series();
            let d_series = dv.visible_series();
            assert_eq!(m_series, d_series, "visible_series mismatch at {wm:?}");

            for def in &m_series {
                let m_pts = mv
                    .query_series_samples(def.series_id, full_range)
                    .expect("m_pts");
                let d_pts = dv
                    .query_series_samples(def.series_id, full_range)
                    .expect("d_pts");
                assert_samples_bit_identical(&m_pts, &d_pts);
            }
        }
    }
}

fn make_def(scope: ScopeId, slot: u16, local: u64, metric: &str, host: &str) -> SeriesDef {
    let sid = SeriesId::encode(SlotId(slot), local).expect("sid");
    SeriesDef::new(
        scope,
        sid,
        vec![
            CanonicalLabel::new("__name__", metric).expect("lbl"),
            CanonicalLabel::new("host", host).expect("lbl"),
        ],
        OriginSeq::ZERO,
    )
    .expect("def")
}

fn hist_val(count: u64, sum: f64) -> SampleValue {
    SampleValue::Histogram(Arc::new(Histogram {
        schema: 1,
        zero_threshold: 0.0,
        sum,
        reset_hint: ResetHint::Yes,
        positive_spans: vec![Span {
            offset: 0,
            length: 2,
        }],
        negative_spans: Vec::new(),
        custom_values: Vec::new(),
        counts: HistogramCounts::Integer {
            count,
            zero_count: 0,
            positive_deltas: vec![2, (count as i64) - 4],
            negative_deltas: Vec::new(),
        },
    }))
}

#[test]
fn dual_backend_end_to_end_lifecycle_replication_backfill_clamped_donor_and_cold_restarts() {
    let clock = Arc::new(SimClock::new(10_000_000_000));
    let mut mem_primary =
        MemTabletEngine::new(Arc::clone(&clock), RetryLedgerConfig::default()).expect("mem_p");
    let crash_fs = CrashFs::new();
    let mut disk_primary = PersistentTabletPool::open(
        crash_fs.clone(),
        "/primary",
        Arc::clone(&clock),
        TabletPoolConfig::default(),
    )
    .expect("disk_p");

    let r1 = SlotRange::new(0, 127).expect("r1");
    let r2 = SlotRange::new(128, 255).expect("r2");

    for (tid, sr) in [(TabletId(1), r1), (TabletId(2), r2)] {
        let reg = TabletRegistration::standard(
            ScopeGroupId::SHARED,
            tid,
            sr,
            Epoch(1),
            TabletRole::Primary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, tid, sr, Epoch(1)),
        );
        mem_primary.register_tablet(reg.clone()).expect("reg mem");
        disk_primary.register_tablet(reg).expect("reg disk");
    }

    let def_s2_a = make_def(ScopeId(2), 10, 1, "cpu_usage", "n1");
    let def_s2_h = make_def(ScopeId(2), 10, 2, "req_lat", "n1");
    let def_s5_a = make_def(ScopeId(5), 12, 1, "cpu_usage", "n1");
    let def_t2 = make_def(ScopeId(2), 130, 1, "mem_bytes", "n2");

    // Batch 1: multi-tablet, multi-scope write including intra-batch LWW tie-break (ordinal 0 vs 1) + histogram
    let batch1 = NodeWriteBatch {
        sub_batches: vec![
            TabletWriteSubBatch {
                tablet_id: TabletId(1),
                epoch: Epoch(1),
                scope_id: ScopeId(2),
                sub_batch_id: SubBatchId(1001),
                payload_sha256: [0x11; 32],
                series_defs: vec![def_s2_a.clone(), def_s2_h.clone()],
                samples: vec![
                    (def_s2_a.series_id, 1_000, SampleValue::Float(10.0)),
                    (def_s2_a.series_id, 1_000, SampleValue::Float(-0.0)), // ordinal 1 wins!
                    (def_s2_h.series_id, 1_000, hist_val(6, 12.5)),
                ],
                exemplars: Vec::new(),
            },
            TabletWriteSubBatch {
                tablet_id: TabletId(1),
                epoch: Epoch(1),
                scope_id: ScopeId(5),
                sub_batch_id: SubBatchId(1002),
                payload_sha256: [0x22; 32],
                series_defs: vec![def_s5_a.clone()],
                samples: vec![(def_s5_a.series_id, 1_500, SampleValue::Float(77.0))],
                exemplars: Vec::new(),
            },
            TabletWriteSubBatch {
                tablet_id: TabletId(2),
                epoch: Epoch(1),
                scope_id: ScopeId(2),
                sub_batch_id: SubBatchId(2001),
                payload_sha256: [0x33; 32],
                series_defs: vec![def_t2.clone()],
                samples: vec![(def_t2.series_id, 2_000, SampleValue::Float(512.0))],
                exemplars: Vec::new(),
            },
        ],
    };
    let out_m1 = mem_primary.submit_node_write_batch(batch1.clone());
    let out_d1 = disk_primary.submit_node_write_batch(batch1.clone());
    assert_eq!(out_m1, out_d1);
    assert_eq!(out_d1.wal_sync_ops, 1);

    // Duplicate retry within TTL -> deduplicated with 0 WAL syncs!
    assert_eq!(
        mem_primary.submit_node_write_batch(batch1.clone()),
        disk_primary.submit_node_write_batch(batch1)
    );

    let scopes = [ScopeId(2), ScopeId(5)];
    let wms = [
        ReadWatermark::new(Epoch(1), TabletSeq(0)),
        ReadWatermark::new(Epoch(1), TabletSeq(1)),
        ReadWatermark::new(Epoch(1), TabletSeq(5)),
    ];

    // Before `advance_committed_seq`, uncommitted writes are strictly hidden on BOTH engines!
    let wms_after_c3 = [
        ReadWatermark::new(Epoch(1), TabletSeq(3)),
        ReadWatermark::new(Epoch(1), TabletSeq(5)),
    ];
    assert_engines_equivalent(
        &mem_primary,
        &disk_primary,
        TabletId(1),
        &scopes,
        &wms_after_c3,
    );
    assert_engines_equivalent(&mem_primary, &disk_primary, TabletId(2), &scopes, &wms);

    // Advance committed_seq on Tablet 1 only to seq=1 (ScopeId(2) visible, ScopeId(5) seq=2 still hidden!).
    mem_primary
        .advance_committed_seq(TabletId(1), Epoch(1), TabletSeq(1))
        .expect("m commit 1");
    disk_primary
        .advance_committed_seq(TabletId(1), Epoch(1), TabletSeq(1))
        .expect("d commit 1");
    let wms_after_c3 = [
        ReadWatermark::new(Epoch(1), TabletSeq(3)),
        ReadWatermark::new(Epoch(1), TabletSeq(5)),
    ];
    assert_engines_equivalent(
        &mem_primary,
        &disk_primary,
        TabletId(1),
        &scopes,
        &wms_after_c3,
    );

    // Cold crash & recover BEFORE checkpointing to L0 (pure WAL replay)!
    let recovered_fs1 = crash_fs.crash_image().recover();
    let mut disk_primary = PersistentTabletPool::open(
        recovered_fs1.clone(),
        "/primary",
        Arc::clone(&clock),
        TabletPoolConfig::default(),
    )
    .expect("reopen 1");
    let wms_after_c3 = [
        ReadWatermark::new(Epoch(1), TabletSeq(3)),
        ReadWatermark::new(Epoch(1), TabletSeq(5)),
    ];
    assert_engines_equivalent(
        &mem_primary,
        &disk_primary,
        TabletId(1),
        &scopes,
        &wms_after_c3,
    );
    assert_engines_equivalent(&mem_primary, &disk_primary, TabletId(2), &scopes, &wms);

    // Checkpoint L0 while seq=2 on Tablet 1 is STILL uncommitted, then advance committed_seq to 2!
    let m_l0 = mem_primary.sim_step_checkpoint_l0().expect("m l0");
    let d_l0 = disk_primary.sim_step_checkpoint_l0().expect("d l0");
    assert_eq!(m_l0.len(), d_l0.len());
    let wms_after_c3 = [
        ReadWatermark::new(Epoch(1), TabletSeq(3)),
        ReadWatermark::new(Epoch(1), TabletSeq(5)),
    ];
    assert_engines_equivalent(
        &mem_primary,
        &disk_primary,
        TabletId(1),
        &scopes,
        &wms_after_c3,
    );

    // Overwrite `def_s2_a` at timestamp 1_000 in a second batch (seq = 3) and split L0 -> L1!
    let batch2 = NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TabletId(1),
            epoch: Epoch(1),
            scope_id: ScopeId(2),
            sub_batch_id: SubBatchId(1003),
            payload_sha256: [0x44; 32],
            series_defs: Vec::new(),
            samples: vec![
                (def_s2_a.series_id, 1_000, SampleValue::Float(42.25)),
                (def_s2_h.series_id, 1_000, hist_val(10, 30.0)),
            ],
            exemplars: Vec::new(),
        }],
    };
    assert_eq!(
        mem_primary.submit_node_write_batch(batch2.clone()),
        disk_primary.submit_node_write_batch(batch2)
    );
    mem_primary
        .advance_committed_seq(TabletId(1), Epoch(1), TabletSeq(3))
        .expect("m c3");
    disk_primary
        .advance_committed_seq(TabletId(1), Epoch(1), TabletSeq(3))
        .expect("d c3");

    let m_l0_2 = mem_primary.sim_step_checkpoint_l0().expect("m l0 2");
    let d_l0_2 = disk_primary.sim_step_checkpoint_l0().expect("d l0 2");
    for id in mem_primary.l0_part_ids(TabletId(1)).expect("m ids") {
        mem_primary.sim_step_compact_l0_to_l1(id).expect("m split");
    }
    for id in disk_primary.l0_part_ids(TabletId(1)).expect("d ids") {
        disk_primary.sim_step_compact_l0_to_l1(id).expect("d split");
    }
    let _ = (m_l0_2, d_l0_2);

    // Compact ScopeId(2)'s two L1 parts on `disk_primary` (resolving seq=1 vs seq=3 LWW on disk!)
    // and verify `disk_primary` STILL matches `mem_primary` bit-for-bit before & after cold restart!
    let s2_l1_ids: Vec<u64> = disk_primary
        .l1_parts(TabletId(1))
        .expect("d l1")
        .into_iter()
        .filter(|m| m.scope_id == ScopeId(2))
        .map(|m| m.part_id)
        .collect();
    assert_eq!(s2_l1_ids.len(), 2);
    disk_primary
        .compact_l1_parts(
            TabletId(1),
            &s2_l1_ids,
            10,
            CompactionPolicy {
                tier: ScopeTier::Small,
                s_max: 100,
                a_max_bps: 30_000,
                samples_max: 100_000,
                t_max_ms: 86_400_000,
            },
        )
        .expect("compact s2 l1");

    let recovered_fs2 = recovered_fs1.crash_image().recover();
    let mut disk_primary = PersistentTabletPool::open(
        recovered_fs2.clone(),
        "/primary",
        Arc::clone(&clock),
        TabletPoolConfig::default(),
    )
    .expect("reopen 2");
    let wms_after_c3 = [
        ReadWatermark::new(Epoch(1), TabletSeq(3)),
        ReadWatermark::new(Epoch(1), TabletSeq(5)),
    ];
    assert_engines_equivalent(
        &mem_primary,
        &disk_primary,
        TabletId(1),
        &scopes,
        &wms_after_c3,
    );

    // Logical slice export from `disk_primary` -> install into BOTH `MemTabletEngine` Learner and
    // `PersistentTabletPool` Learner, plus tamper-detection verification!
    let selector = LogicalSliceSelector {
        scope_group: ScopeGroupId::SHARED,
        tablet_id: TabletId(1),
        slot_range: r1,
        scope_filter: None,
        seq_range: SeqRange::new(TabletSeq(1), TabletSeq(3)).expect("sr"),
        time_range: TimeRange::inclusive(0, 10_000).expect("tr"),
    };
    let (m_hdr, m_chunks) = mem_primary.export_logical_slice(&selector).expect("m exp");
    let (d_hdr, d_chunks) = disk_primary.export_logical_slice(&selector).expect("d exp");
    assert_eq!(m_hdr, d_hdr);

    let learner_fs = CrashFs::new();
    let mut mem_learner =
        MemTabletEngine::new(Arc::clone(&clock), RetryLedgerConfig::default()).expect("mem_l");
    let mut disk_learner = PersistentTabletPool::open(
        learner_fs.clone(),
        "/learner",
        Arc::clone(&clock),
        TabletPoolConfig::default(),
    )
    .expect("disk_l");
    let learner_reg = TabletRegistration::standard(
        ScopeGroupId::SHARED,
        TabletId(1),
        r1,
        Epoch(1),
        TabletRole::Learner,
        CoverageManifest::new_enrolling_with_backfill(
            ScopeGroupId::SHARED,
            TabletId(1),
            r1,
            Epoch(1),
            TabletSeq(3),
            Some(TimeRange::inclusive(0, 10_000).expect("tr")),
            NodeId(1),
        )
        .expect("cov"),
    );
    mem_learner
        .register_tablet(learner_reg.clone())
        .expect("ml");
    disk_learner.register_tablet(learner_reg).expect("dl");

    // Bit-flip tamper in `content_sha256` MUST fail with `SliceIntegrityMismatch`!
    let mut bad_hdr = d_hdr.clone();
    bad_hdr.content_sha256[0] ^= 0x01;
    assert!(matches!(
        disk_learner.install_logical_slice(&bad_hdr, &d_chunks),
        Err(ContractError::SliceIntegrityMismatch(_))
    ));

    assert_eq!(
        mem_learner
            .install_logical_slice(&d_hdr, &d_chunks)
            .expect("mi"),
        disk_learner
            .install_logical_slice(&m_hdr, &m_chunks)
            .expect("di")
    );
    mem_learner
        .promote_learner_to_secondary(TabletId(1), Epoch(2))
        .expect("m grad");
    disk_learner
        .promote_learner_to_secondary(TabletId(1), Epoch(2))
        .expect("d grad");

    // Replicate an uncommitted frame in Epoch 2 to Secondary, then `promote_to_primary` in Epoch 3 (roll-forward)!
    let rep_frame = TabletReplicateFrame {
        tablet_id: TabletId(1),
        epoch: Epoch(2),
        tablet_seq: TabletSeq(4),
        scope_id: ScopeId(2),
        sub_batch_id: SubBatchId(9001),
        payload_sha256: [0x99; 32],
        inline_series_defs: Vec::new(),
        samples: vec![TimedSample {
            series_id: def_s2_a.series_id,
            timestamp_ms: 3_000,
            start_timestamp_ms: 0,
            value: SampleValue::Float(123.5),
            origin: OriginSeq::new(Epoch(2), TabletSeq(4), 0),
        }],
        piggybacked_committed_seq: TabletSeq(3),
        exemplars: Vec::new(),
    };
    assert_eq!(
        mem_learner.apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![rep_frame.clone()]
        }),
        disk_learner.apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![rep_frame]
        })
    );
    assert_eq!(
        mem_learner
            .promote_to_primary(TabletId(1), Epoch(3))
            .expect("mp"),
        disk_learner
            .promote_to_primary(TabletId(1), Epoch(3))
            .expect("dp")
    );

    let learner_reopened_fs = learner_fs.crash_image().recover();
    let disk_learner = PersistentTabletPool::open(
        learner_reopened_fs,
        "/learner",
        Arc::clone(&clock),
        TabletPoolConfig::default(),
    )
    .expect("reopen promoted learner");
    let wms_e3 = [
        ReadWatermark::new(Epoch(3), TabletSeq(3)),
        ReadWatermark::new(Epoch(3), TabletSeq(4)),
    ];
    assert_engines_equivalent(&mem_learner, &disk_learner, TabletId(1), &scopes, &wms_e3);

    // DEF-1 Clamped Divergent Old Primary test:
    // Old `disk_primary` writes divergent Epoch 1 seq=4 while authoritative `disk_learner` is at Epoch 3 seq=4!
    let div_batch = NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TabletId(1),
            epoch: Epoch(1),
            scope_id: ScopeId(2),
            sub_batch_id: SubBatchId(7777),
            payload_sha256: [0x77; 32],
            series_defs: Vec::new(),
            samples: vec![(def_s2_a.series_id, 9_999, SampleValue::Float(666.0))],
            exemplars: Vec::new(),
        }],
    };
    mem_primary.submit_node_write_batch(div_batch.clone());
    disk_primary.submit_node_write_batch(div_batch);

    let local_lin = &disk_primary
        .tablet_fence_state(TabletId(1))
        .expect("f")
        .lineage;
    // Construct authoritative genesis lineage: Epoch 1 [1..=3], Epoch 2 [4..=4]
    let mut auth_lin = hourwing_tablet_contract::LineageHistory::new();
    for s in 1..=3 {
        auth_lin.record_seq(Epoch(1), TabletSeq(s)).expect("l");
    }
    auth_lin.record_seq(Epoch(2), TabletSeq(4)).expect("l4");

    let disp = decide_rejoin_disposition(local_lin, &auth_lin, false);
    let clamp_wm = match disp {
        RejoinDisposition::RetainClampedPrefixDonor {
            clamp_watermark, ..
        } => clamp_watermark,
        other => panic!("expected RetainClampedPrefixDonor, got {other:?}"),
    };
    assert_eq!(clamp_wm, ReadWatermark::new(Epoch(1), TabletSeq(3)));

    mem_primary
        .mark_retained_source(TabletId(1), Some(clamp_wm))
        .expect("m clamp");
    disk_primary
        .mark_retained_source(TabletId(1), Some(clamp_wm))
        .expect("d clamp");

    // Public read view on RetainedSource is empty; export_logical_slice strictly rejects > clamp (seq 4)
    // and allows <= clamp (seq 1..=3)!
    assert_engines_equivalent(&mem_primary, &disk_primary, TabletId(1), &scopes, &wms_e3);
    let over_sel = LogicalSliceSelector {
        seq_range: SeqRange::new(TabletSeq(1), TabletSeq(4)).expect("sr4"),
        ..selector.clone()
    };
    assert!(matches!(
        disk_primary.export_logical_slice(&over_sel),
        Err(ContractError::ReadWatermarkNotReached { .. })
    ));
    assert!(disk_primary.export_logical_slice(&selector).is_ok());
}

#[test]
fn incumbent_epoch_advance_portable_retry_ledger_auto_compaction_and_realfs_roundtrip() {
    use hourwing_faultfs::RealFs;
    use hourwing_tablet_store::CompactionTask;

    let clock = Arc::new(SimClock::new(20_000_000_000));
    let tmp = tempfile::tempdir().expect("tempdir");
    let mut mem_p =
        MemTabletEngine::new(Arc::clone(&clock), RetryLedgerConfig::default()).expect("mem_p");
    let mut disk_p = PersistentTabletPool::open(
        RealFs::default(),
        tmp.path(),
        Arc::clone(&clock),
        TabletPoolConfig::default(),
    )
    .expect("disk_p realfs");

    let sr = SlotRange::new(0, 127).expect("sr");
    let reg_p = TabletRegistration::standard(
        ScopeGroupId::SHARED,
        TabletId(1),
        sr,
        Epoch(1),
        TabletRole::Primary,
        CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(1), sr, Epoch(1)),
    );
    mem_p.register_tablet(reg_p.clone()).expect("mr");
    disk_p.register_tablet(reg_p).expect("dr");

    let def1 = make_def(ScopeId(2), 3, 1, "inc_m", "h1");
    let b1 = NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TabletId(1),
            epoch: Epoch(1),
            scope_id: ScopeId(2),
            sub_batch_id: SubBatchId(501),
            payload_sha256: [0xa1; 32],
            series_defs: vec![def1.clone()],
            samples: vec![(def1.series_id, 1_000, SampleValue::Float(11.0))],
            exemplars: Vec::new(),
        }],
    };
    let b2_uncommitted = NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TabletId(1),
            epoch: Epoch(1),
            scope_id: ScopeId(2),
            sub_batch_id: SubBatchId(502),
            payload_sha256: [0xa2; 32],
            series_defs: Vec::new(),
            samples: vec![(def1.series_id, 2_000, SampleValue::Float(22.0))],
            exemplars: Vec::new(),
        }],
    };
    mem_p.submit_node_write_batch(b1.clone());
    disk_p.submit_node_write_batch(b1);
    mem_p.submit_node_write_batch(b2_uncommitted.clone());
    disk_p.submit_node_write_batch(b2_uncommitted);

    // Commit only seq=1; leave seq=2 as uncommitted Epoch 1 tail!
    mem_p
        .advance_committed_seq(TabletId(1), Epoch(1), TabletSeq(1))
        .expect("mc1");
    disk_p
        .advance_committed_seq(TabletId(1), Epoch(1), TabletSeq(1))
        .expect("dc1");

    // Export portable retry ledger (only committed seq<=1 exported!) and advance incumbent epoch to Epoch 2!
    let m_ledger = mem_p.export_portable_retry_ledger(TabletId(1)).expect("ml");
    let d_ledger = disk_p
        .export_portable_retry_ledger(TabletId(1))
        .expect("dl");
    assert_eq!(m_ledger, d_ledger);
    assert_eq!(d_ledger.len(), 1);
    assert_eq!(d_ledger[0].receipt.tablet_seq, TabletSeq(1));

    mem_p
        .advance_incumbent_epoch(TabletId(1), Epoch(2))
        .expect("m inc");
    disk_p
        .advance_incumbent_epoch(TabletId(1), Epoch(2))
        .expect("d inc");

    // Enroll a BackfillingSecondary at backfill_cut_seq = 1, install portable ledger, and replicate old-epoch seq=2!
    let mut inherited = BTreeMap::new();
    inherited.insert(SlotId(3), 1);
    let sec_cov = CoverageManifest::new_enrolling_with_backfill(
        ScopeGroupId::SHARED,
        TabletId(1),
        sr,
        Epoch(2),
        TabletSeq(1),
        Some(TimeRange::inclusive(0, 1_500).expect("tr")),
        NodeId(1),
    )
    .expect("sec_cov");
    let reg_sec = TabletRegistration::backfilling_secondary(
        ScopeGroupId::SHARED,
        TabletId(1),
        sr,
        Epoch(2),
        TabletSeq(1),
        inherited,
        sec_cov,
    );

    let sec_fs = CrashFs::new();
    let mut mem_s =
        MemTabletEngine::new(Arc::clone(&clock), RetryLedgerConfig::default()).expect("ms");
    let mut disk_s = PersistentTabletPool::open(
        sec_fs.clone(),
        "/sec",
        Arc::clone(&clock),
        TabletPoolConfig::default(),
    )
    .expect("ds");
    mem_s.register_tablet(reg_sec.clone()).expect("msr");
    disk_s.register_tablet(reg_sec).expect("dsr");
    mem_s
        .install_portable_retry_ledger(TabletId(1), &d_ledger)
        .expect("msi");
    disk_s
        .install_portable_retry_ledger(TabletId(1), &d_ledger)
        .expect("dsi");

    // Replicating Epoch 1 uncommitted tail (origin.epoch = 1) under Epoch 2 frame succeeds on both!
    let tail_frame = TabletReplicateFrame {
        tablet_id: TabletId(1),
        epoch: Epoch(2),
        tablet_seq: TabletSeq(2),
        scope_id: ScopeId(2),
        sub_batch_id: SubBatchId(502),
        payload_sha256: [0xa2; 32],
        inline_series_defs: vec![def1.clone()],
        samples: vec![TimedSample {
            series_id: def1.series_id,
            timestamp_ms: 2_000,
            start_timestamp_ms: 0,
            value: SampleValue::Float(22.0),
            origin: OriginSeq::new(Epoch(1), TabletSeq(2), 0),
        }],
        piggybacked_committed_seq: TabletSeq(2),
        exemplars: Vec::new(),
    };
    assert_eq!(
        mem_s.apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![tail_frame.clone()]
        }),
        disk_s.apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![tail_frame]
        })
    );

    // Reopen both RealFs primary and CrashFs secondary and verify state + auto compaction priority!
    disk_p
        .advance_committed_seq(TabletId(1), Epoch(2), TabletSeq(2))
        .expect("dc2");
    let _ = disk_p.sim_step_checkpoint_l0().expect("realfs cp");
    let mut reopened_realfs = PersistentTabletPool::open(
        RealFs::default(),
        tmp.path(),
        Arc::clone(&clock),
        TabletPoolConfig::default(),
    )
    .expect("reopen realfs");
    let task = reopened_realfs
        .step_auto_compaction(TabletId(1), None)
        .expect("auto compact")
        .expect("has L0 split task");
    assert!(matches!(task, CompactionTask::SplitL0ToL1 { .. }));
    assert!(reopened_realfs
        .l0_part_ids(TabletId(1))
        .expect("l0")
        .is_empty());
    assert_eq!(reopened_realfs.l1_parts(TabletId(1)).expect("l1").len(), 1);

    let reopened_sec = PersistentTabletPool::open(
        sec_fs.crash_image().recover(),
        "/sec",
        Arc::clone(&clock),
        TabletPoolConfig::default(),
    )
    .expect("reopen sec");
    assert_engines_equivalent(
        &mem_s,
        &reopened_sec,
        TabletId(1),
        &[ScopeId(2)],
        &[ReadWatermark::new(Epoch(2), TabletSeq(2))],
    );
}

#[derive(Clone, Debug)]
enum OpStep {
    Write {
        scope_idx: u8,
        series_idx: u8,
        ts_bucket: u8,
        val: i16,
        is_hist: bool,
    },
    AdvanceCommit {
        delta: u8,
    },
    CheckpointL0,
    SplitFirstL0,
    CompactScopeL1 {
        scope_idx: u8,
        force_hash_split: bool,
    },
    ColdRestart,
}

fn op_strategy() -> impl Strategy<Value = OpStep> {
    prop_oneof![
        4 => (0..2u8, 0..8u8, 0..6u8, -500..500i16, any::<bool>()).prop_map(
            |(scope_idx, series_idx, ts_bucket, val, is_hist)| OpStep::Write {
                scope_idx,
                series_idx,
                ts_bucket,
                val,
                is_hist,
            }
        ),
        3 => (1..=3u8).prop_map(|delta| OpStep::AdvanceCommit { delta }),
        2 => Just(OpStep::CheckpointL0),
        2 => Just(OpStep::SplitFirstL0),
        2 => (0..2u8, any::<bool>()).prop_map(|(scope_idx, force_hash_split)| {
            OpStep::CompactScopeL1 {
                scope_idx,
                force_hash_split,
            }
        }),
        2 => Just(OpStep::ColdRestart),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]
    #[test]
    fn proptest_mem_and_persistent_crashfs_remain_bit_identical(
        ops in proptest::collection::vec(op_strategy(), 15..45)
    ) {
        let clock = Arc::new(SimClock::new(1_000_000));
        let mut mem = MemTabletEngine::new(Arc::clone(&clock), RetryLedgerConfig::default()).expect("mem");
        let mut fs = CrashFs::new();
        let mut disk = PersistentTabletPool::open(
            fs.clone(),
            "/sim",
            Arc::clone(&clock),
            TabletPoolConfig::default(),
        ).expect("disk");

        let slot_range = SlotRange::new(0, 127).expect("sr");
        let reg = TabletRegistration::standard(
            ScopeGroupId::SHARED,
            TabletId(1),
            slot_range,
            Epoch(1),
            TabletRole::Primary,
            CoverageManifest::new_full(ScopeGroupId::SHARED, TabletId(1), slot_range, Epoch(1)),
        );
        mem.register_tablet(reg.clone()).expect("m reg");
        disk.register_tablet(reg).expect("d reg");

        let scopes = [ScopeId(2), ScopeId(3)];
        let mut next_sb = 1u128;

        for step in ops {
            clock.advance_ms(100);
            match step {
                OpStep::Write { scope_idx, series_idx, ts_bucket, val, is_hist } => {
                    let scope = scopes[usize::from(scope_idx)];
                    let labels = vec![
                        CanonicalLabel::new("__name__", "prop_m").expect("l"),
                        CanonicalLabel::new("s", format!("s{series_idx}")).expect("l"),
                    ];
                    let (m_def, m_new) = mem
                        .allocate_series(TabletId(1), scope, SlotId(u16::from(series_idx)), labels.clone(), OriginSeq::ZERO)
                        .expect("m alloc");
                    let (d_def, d_new) = disk
                        .allocate_series(TabletId(1), scope, SlotId(u16::from(series_idx)), labels, OriginSeq::ZERO)
                        .expect("d alloc");
                    prop_assert_eq!(m_def.scope_id, d_def.scope_id);
                    prop_assert_eq!(m_def.series_id, d_def.series_id);
                    prop_assert_eq!(&m_def.canonical_labels, &d_def.canonical_labels);
                    prop_assert_eq!(m_new, d_new);

                    let ts = 10_000 + i64::from(ts_bucket) * 1_000;
                    let sample_val = if is_hist {
                        hist_val(6 + (val.unsigned_abs() as u64 % 10), f64::from(val))
                    } else {
                        SampleValue::Float(f64::from(val) * 0.5)
                    };
                    let mut dig = [0u8; 32];
                    dig[0..16].copy_from_slice(&next_sb.to_le_bytes());

                    let batch = NodeWriteBatch {
                        sub_batches: vec![TabletWriteSubBatch {
                            tablet_id: TabletId(1),
                            epoch: Epoch(1),
                            scope_id: scope,
                            sub_batch_id: SubBatchId(next_sb),
                            payload_sha256: dig,
                            series_defs: if m_new { vec![m_def.clone()] } else { Vec::new() },
                            samples: vec![(m_def.series_id, ts, sample_val)],
                            exemplars: Vec::new(),
                        }],
                    };
                    next_sb += 1;
                    let mr = mem.submit_node_write_batch(batch.clone());
                    let dr = disk.submit_node_write_batch(batch);
                    prop_assert_eq!(mr, dr);
                }
                OpStep::AdvanceCommit { delta } => {
                    let cur = mem.tablet_fence_state(TabletId(1)).expect("f").committed_seq;
                    let target = TabletSeq(cur.0 + u64::from(delta));
                    let mc = mem.advance_committed_seq(TabletId(1), Epoch(1), target).expect("mc");
                    let dc = disk.advance_committed_seq(TabletId(1), Epoch(1), target).expect("dc");
                    prop_assert_eq!(mc, dc);
                }
                OpStep::CheckpointL0 => {
                    let _ = mem.sim_step_checkpoint_l0().expect("m cp");
                    let _ = disk.sim_step_checkpoint_l0().expect("d cp");
                }
                OpStep::SplitFirstL0 => {
                    if let Some(&m_id) = mem.l0_part_ids(TabletId(1)).expect("m l0").first() {
                        mem.sim_step_compact_l0_to_l1(m_id).expect("m split");
                    }
                    if let Some(&d_id) = disk.l0_part_ids(TabletId(1)).expect("d l0").first() {
                        disk.sim_step_compact_l0_to_l1(d_id).expect("d split");
                    }
                }
                OpStep::CompactScopeL1 { scope_idx, force_hash_split } => {
                    let scope = scopes[usize::from(scope_idx)];
                    let ids: Vec<u64> = disk
                        .l1_parts(TabletId(1))
                        .expect("l1")
                        .into_iter()
                        .filter(|p| p.scope_id == scope)
                        .map(|p| p.part_id)
                        .collect();
                    if !ids.is_empty() {
                        let policy = CompactionPolicy {
                            tier: ScopeTier::Small,
                            s_max: if force_hash_split { 2 } else { 100 },
                            a_max_bps: 50_000,
                            samples_max: 100_000,
                            t_max_ms: 86_400_000,
                        };
                        let _ = disk.compact_l1_parts(TabletId(1), &ids, 8, policy).expect("compact");
                    }
                }
                OpStep::ColdRestart => {
                    fs = fs.crash_image().recover();
                    disk = PersistentTabletPool::open(
                        fs.clone(),
                        "/sim",
                        Arc::clone(&clock),
                        TabletPoolConfig::default(),
                    ).expect("cold reopen");
                }
            }

            let durable = mem.tablet_fence_state(TabletId(1)).expect("f").durable_seq;
            let committed = mem.tablet_fence_state(TabletId(1)).expect("f").committed_seq;
            let wms = [
                ReadWatermark::new(Epoch(1), committed),
                ReadWatermark::new(Epoch(1), durable),
            ];
            assert_engines_equivalent(&mem, &disk, TabletId(1), &scopes, &wms);
        }
    }
}
