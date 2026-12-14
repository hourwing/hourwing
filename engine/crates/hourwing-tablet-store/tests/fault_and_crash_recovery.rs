// SPDX-License-Identifier: Apache-2.0
//! V4 Fault injection (`FaultFs`: `EIO`, `ENOSPC`, `SyncFailure`, `ShortWrite`, `ShortRead`,
//! `TornWrite`) and bounded crash-image enumeration (`CrashFs::start_recording` + `crash_images` /
//! `namespace_images`) across WAL group commit, L0 checkpoint (`HWTBL0P1`), L0->L1 per-scope split,
//! L1+ union merge, `2^k` hash split (`HWPART01`), and `HWTBMAN1` `atomic_replace`.

use hourwing_faultfs::{Action, CrashFs, FaultFs, Fs, Op, PathMatch, Rule};
use hourwing_tablet_contract::{
    CanonicalLabel, CommittedReadView, CompactionPolicy, ContractError, CoverageManifest, Epoch,
    MemTabletEngine, NodeWriteBatch, OriginSeq, ReadWatermark, RetryLedgerConfig, SampleValue,
    ScopeGroupId, ScopeId, ScopeTier, SimClock, SimStepEngine, SlotId, SlotRange, SubBatchId,
    TabletId, TabletRegistration, TabletRole, TabletSeq, TabletStorageEngine, TabletWriteSubBatch,
    TimeRange,
};
use hourwing_tablet_store::{PersistentTabletPool, TabletPoolConfig};
use std::path::Path;
use std::sync::Arc;

fn seed_baseline_cluster() -> (
    Arc<SimClock>,
    MemTabletEngine<SimClock>,
    CrashFs,
    PersistentTabletPool<CrashFs, SimClock>,
) {
    let clock = Arc::new(SimClock::new(5_000_000));
    let mut mem =
        MemTabletEngine::new(Arc::clone(&clock), RetryLedgerConfig::default()).expect("m");
    let crash_fs = CrashFs::new();
    let mut disk = PersistentTabletPool::open(
        crash_fs.clone(),
        "/v4",
        Arc::clone(&clock),
        TabletPoolConfig::default(),
    )
    .expect("d");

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

    // Write & commit 6 series across ScopeId(2) and ScopeId(3) so baseline data is confirmed.
    for round in 1..=2u64 {
        let mut s2_defs = Vec::new();
        let mut s2_pts = Vec::new();
        for i in 1..=6u64 {
            let sid_idx = (round - 1) * 6 + i;
            let labels = vec![
                CanonicalLabel::new("__name__", "v4_metric").expect("l"),
                CanonicalLabel::new("id", format!("{sid_idx}")).expect("l"),
            ];
            let (m_def, is_new) = mem
                .allocate_series(
                    TabletId(1),
                    ScopeId(2),
                    SlotId(1),
                    labels.clone(),
                    OriginSeq::ZERO,
                )
                .expect("ma");
            let (d_def, _) = disk
                .allocate_series(TabletId(1), ScopeId(2), SlotId(1), labels, OriginSeq::ZERO)
                .expect("da");
            assert_eq!(m_def, d_def);
            if is_new {
                s2_defs.push(m_def.clone());
            }
            s2_pts.push((
                m_def.series_id,
                (round * 1_000 + i * 10) as i64,
                SampleValue::Float((sid_idx * 10) as f64),
            ));
        }

        let mut s3_defs = Vec::new();
        let mut s3_pts = Vec::new();
        for i in 1..=3u64 {
            let sid_idx = (round - 1) * 3 + i;
            let labels = vec![
                CanonicalLabel::new("__name__", "v4_other").expect("l"),
                CanonicalLabel::new("id", format!("{sid_idx}")).expect("l"),
            ];
            let (m_def, is_new) = mem
                .allocate_series(
                    TabletId(1),
                    ScopeId(3),
                    SlotId(2),
                    labels.clone(),
                    OriginSeq::ZERO,
                )
                .expect("ma3");
            let _ = disk
                .allocate_series(TabletId(1), ScopeId(3), SlotId(2), labels, OriginSeq::ZERO)
                .expect("da3");
            if is_new {
                s3_defs.push(m_def.clone());
            }
            s3_pts.push((
                m_def.series_id,
                (round * 1_000 + i * 10) as i64,
                SampleValue::Float((sid_idx * 100) as f64),
            ));
        }

        let batch = NodeWriteBatch {
            sub_batches: vec![
                TabletWriteSubBatch {
                    tablet_id: TabletId(1),
                    epoch: Epoch(1),
                    scope_id: ScopeId(2),
                    sub_batch_id: SubBatchId(u128::from(round * 10 + 1)),
                    payload_sha256: [round as u8; 32],
                    series_defs: s2_defs,
                    samples: s2_pts,
                    exemplars: Vec::new(),
                },
                TabletWriteSubBatch {
                    tablet_id: TabletId(1),
                    epoch: Epoch(1),
                    scope_id: ScopeId(3),
                    sub_batch_id: SubBatchId(u128::from(round * 10 + 2)),
                    payload_sha256: [round as u8 + 50; 32],
                    series_defs: s3_defs,
                    samples: s3_pts,
                    exemplars: Vec::new(),
                },
            ],
        };
        mem.submit_node_write_batch(batch.clone());
        disk.submit_node_write_batch(batch);
        let dseq = mem.tablet_fence_state(TabletId(1)).expect("f").durable_seq;
        mem.advance_committed_seq(TabletId(1), Epoch(1), dseq)
            .expect("mc");
        disk.advance_committed_seq(TabletId(1), Epoch(1), dseq)
            .expect("dc");
    }

    (clock, mem, crash_fs, disk)
}

fn verify_recovered_matches_oracle(
    recovered_fs: CrashFs,
    clock: &Arc<SimClock>,
    oracle: &MemTabletEngine<SimClock>,
) {
    let pool = PersistentTabletPool::open(
        recovered_fs.clone(),
        "/v4",
        Arc::clone(clock),
        TabletPoolConfig::default(),
    )
    .expect("recover pool cleanly");

    // Verify ZERO leftover `.tmp` files in `/v4` after recovery!
    for de in recovered_fs.read_dir(Path::new("/v4")).expect("read_dir") {
        let name = de.path.file_name().and_then(|s| s.to_str()).unwrap_or("");
        assert!(
            !name.ends_with(".tmp"),
            "orphan temp file leaked after recovery: {name}"
        );
    }

    let full_tr = TimeRange::inclusive(0, 1_000_000).expect("tr");
    let wm = ReadWatermark::new(Epoch(1), TabletSeq(100));
    for scope in [ScopeId(2), ScopeId(3)] {
        let mv = oracle.open_read_view(TabletId(1), scope, wm).expect("mv");
        let dv = pool.open_read_view(TabletId(1), scope, wm).expect("dv");
        assert_eq!(mv.visible_series(), dv.visible_series());
        for def in mv.visible_series() {
            assert_eq!(
                mv.query_series_samples(def.series_id, full_tr).expect("mp"),
                dv.query_series_samples(def.series_id, full_tr).expect("dp"),
            );
        }
    }
}

#[test]
fn faultfs_wal_write_eio_enospc_sync_failure_and_torn_write_never_advance_durable_seq_and_heal_cleanly(
) {
    for (op, action) in [
        (Op::WriteAt, Action::Enospc),
        (Op::WriteAt, Action::Eio),
        (Op::WriteAt, Action::TornWrite(29)),
        (Op::SyncData, Action::SyncFailure),
    ] {
        let (clock, oracle, crash_fs, _disk) = seed_baseline_cluster();
        let base_fs = crash_fs.crash_image().recover();
        let baseline_durable = oracle
            .tablet_fence_state(TabletId(1))
            .expect("f")
            .durable_seq;

        let fault_fs = FaultFs::new(
            base_fs.clone(),
            42,
            vec![Rule::once(
                op,
                PathMatch::Exact("/v4/wal-0000000000000001.log".into()),
                action,
            )],
        )
        .expect("fault_fs");

        let mut pool = PersistentTabletPool::open(
            fault_fs.clone(),
            "/v4",
            Arc::clone(&clock),
            TabletPoolConfig::default(),
        )
        .expect("open under fault_fs");

        let (new_def, _) = pool
            .allocate_series(
                TabletId(1),
                ScopeId(2),
                SlotId(5),
                vec![CanonicalLabel::new("__name__", "unconfirmed").expect("l")],
                OriginSeq::ZERO,
            )
            .expect("alloc");

        let outcome = pool.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![TabletWriteSubBatch {
                tablet_id: TabletId(1),
                epoch: Epoch(1),
                scope_id: ScopeId(2),
                sub_batch_id: SubBatchId(9999),
                payload_sha256: [0xee; 32],
                series_defs: vec![new_def.clone()],
                samples: vec![(new_def.series_id, 50_000, SampleValue::Float(1.0))],
                exemplars: Vec::new(),
            }],
        });

        // Write/sync failed -> session MUST be poisoned AND `durable_seq` MUST NOT advance!
        assert_eq!(fault_fs.faults().len(), 1, "fault rule must have fired");
        assert_eq!(outcome.wal_sync_ops, 0);
        assert!(matches!(
            &outcome.results[0],
            Err(ContractError::StorageIo(_))
        ));
        assert!(pool.is_poisoned());
        assert_eq!(
            pool.tablet_fence_state(TabletId(1)).expect("f").durable_seq,
            baseline_durable,
            "failed WAL write/sync must NEVER advance durable_seq"
        );

        // Subsequent writes on poisoned session immediately fail-stop!
        let second = pool.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![TabletWriteSubBatch {
                tablet_id: TabletId(1),
                epoch: Epoch(1),
                scope_id: ScopeId(2),
                sub_batch_id: SubBatchId(10000),
                payload_sha256: [0xef; 32],
                series_defs: Vec::new(),
                samples: Vec::new(),
                exemplars: Vec::new(),
            }],
        });
        assert!(second.results[0].is_err());

        // Cold recovery heals any torn WAL tail and matches baseline oracle 100%!
        verify_recovered_matches_oracle(base_fs.crash_image().recover(), &clock, &oracle);
    }
}

#[test]
fn faultfs_sweeps_every_io_step_across_l0_checkpoint_l0_split_union_merge_and_2k_hash_split() {
    let (clock, mut oracle, crash_fs, mut disk) = seed_baseline_cluster();

    // Test Stage A: Sweep fault injection across EVERY write/sync/rename step of `sim_step_checkpoint_l0`!
    for nth in 1..=8u64 {
        for (op, action) in [
            (Op::WriteAt, Action::Enospc),
            (Op::SyncAll, Action::SyncFailure),
            (Op::Rename, Action::Eio),
            (Op::SyncDir, Action::SyncFailure),
        ] {
            let cloned_fs = crash_fs.process_restart();
            let fault_fs = FaultFs::new(
                cloned_fs.clone(),
                7,
                vec![Rule {
                    op,
                    path: PathMatch::Prefix("/v4".into()),
                    action,
                    nth: Some(nth),
                    one_in: 1,
                }],
            )
            .expect("fault_fs");

            let Ok(mut p) = PersistentTabletPool::open(
                fault_fs,
                "/v4",
                Arc::clone(&clock),
                TabletPoolConfig::default(),
            ) else {
                // Fault hit during `open` itself -> underlying durable image still valid!
                verify_recovered_matches_oracle(cloned_fs.crash_image().recover(), &clock, &oracle);
                continue;
            };
            let _ = p.sim_step_checkpoint_l0();
            verify_recovered_matches_oracle(cloned_fs.crash_image().recover(), &clock, &oracle);
        }
    }

    // Advance cleanly through L0 checkpoint so we have a durable L0 part, then sweep `L0 -> L1` split!
    let _ = oracle.sim_step_checkpoint_l0().expect("oracle cp1");
    let l0_1 = disk.sim_step_checkpoint_l0().expect("disk cp1");
    assert_eq!(l0_1.len(), 1);
    let l0_id = l0_1[0].part_id;

    // Test Stage B: Sweep fault injection across `sim_step_compact_l0_to_l1`!
    for nth in 1..=8u64 {
        for (op, action) in [
            (Op::WriteAt, Action::TornWrite(17)),
            (Op::SyncAll, Action::SyncFailure),
            (Op::Rename, Action::Eio),
            (Op::Unlink, Action::Eio),
        ] {
            let cloned_fs = crash_fs.process_restart();
            let fault_fs = FaultFs::new(
                cloned_fs.clone(),
                19,
                vec![Rule {
                    op,
                    path: PathMatch::Prefix("/v4".into()),
                    action,
                    nth: Some(nth),
                    one_in: 1,
                }],
            )
            .expect("fault_fs");

            if let Ok(mut p) = PersistentTabletPool::open(
                fault_fs,
                "/v4",
                Arc::clone(&clock),
                TabletPoolConfig::default(),
            ) {
                let _ = p.sim_step_compact_l0_to_l1(l0_id);
            }
            verify_recovered_matches_oracle(cloned_fs.crash_image().recover(), &clock, &oracle);
        }
    }

    // Complete L0->L1 split cleanly and add a second L1 part on ScopeId(2) to sweep Merge & 2^k HashSplit!
    for id in oracle.l0_part_ids(TabletId(1)).expect("ol0") {
        oracle.sim_step_compact_l0_to_l1(id).expect("osplit");
    }
    disk.sim_step_compact_l0_to_l1(l0_id).expect("dsplit");

    let (extra_def, _) = oracle
        .allocate_series(
            TabletId(1),
            ScopeId(2),
            SlotId(1),
            vec![CanonicalLabel::new("__name__", "v4_extra").expect("l")],
            OriginSeq::ZERO,
        )
        .expect("oa");
    let _ = disk
        .allocate_series(
            TabletId(1),
            ScopeId(2),
            SlotId(1),
            vec![CanonicalLabel::new("__name__", "v4_extra").expect("l")],
            OriginSeq::ZERO,
        )
        .expect("da");
    let extra_batch = NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TabletId(1),
            epoch: Epoch(1),
            scope_id: ScopeId(2),
            sub_batch_id: SubBatchId(555),
            payload_sha256: [0x55; 32],
            series_defs: vec![extra_def.clone()],
            samples: vec![(extra_def.series_id, 9_000, SampleValue::Float(77.0))],
            exemplars: Vec::new(),
        }],
    };
    oracle.submit_node_write_batch(extra_batch.clone());
    disk.submit_node_write_batch(extra_batch);
    let dseq = oracle
        .tablet_fence_state(TabletId(1))
        .expect("f")
        .durable_seq;
    oracle
        .advance_committed_seq(TabletId(1), Epoch(1), dseq)
        .expect("oc");
    disk.advance_committed_seq(TabletId(1), Epoch(1), dseq)
        .expect("dc");
    for id in oracle.sim_step_checkpoint_l0().expect("ocp") {
        oracle.sim_step_compact_l0_to_l1(id.part_id).expect("os2");
    }
    for id in disk.sim_step_checkpoint_l0().expect("dcp") {
        disk.sim_step_compact_l0_to_l1(id.part_id).expect("ds2");
    }

    let s2_ids: Vec<u64> = disk
        .l1_parts(TabletId(1))
        .expect("l1")
        .into_iter()
        .filter(|m| m.scope_id == ScopeId(2))
        .map(|m| m.part_id)
        .collect();
    assert_eq!(s2_ids.len(), 2);

    // Test Stage C: Sweep fault injection across `2^k` HashSplit (`s_max = 3`, `U = 13` -> `2^3 = 8` or `2^2` shards)
    // AND across Union Merge (`s_max = 100`), plus ShortWrite/ShortRead tolerance!
    for s_max in [3u64, 100u64] {
        let policy = CompactionPolicy {
            tier: ScopeTier::Large,
            s_max,
            a_max_bps: 50_000,
            samples_max: 100_000,
            t_max_ms: 86_400_000,
        };
        for nth in 1..=10u64 {
            for (op, action) in [
                (Op::WriteAt, Action::Enospc),
                (Op::SyncAll, Action::SyncFailure),
                (Op::Rename, Action::Eio),
                (Op::Unlink, Action::Eio),
            ] {
                let cloned_fs = crash_fs.process_restart();
                let fault_fs = FaultFs::new(
                    cloned_fs.clone(),
                    31,
                    vec![Rule {
                        op,
                        path: PathMatch::Prefix("/v4".into()),
                        action,
                        nth: Some(nth),
                        one_in: 1,
                    }],
                )
                .expect("fault_fs");

                if let Ok(mut p) = PersistentTabletPool::open(
                    fault_fs,
                    "/v4",
                    Arc::clone(&clock),
                    TabletPoolConfig::default(),
                ) {
                    let _ = p.compact_l1_parts(TabletId(1), &s2_ids, 13, policy);
                }
                verify_recovered_matches_oracle(cloned_fs.crash_image().recover(), &clock, &oracle);
            }
        }
    }

    // Verify ShortWrite + ShortRead are handled transparently without error via `write_all_at` / `read_exact_at`!
    let short_fs = FaultFs::new(
        crash_fs.process_restart(),
        99,
        vec![
            Rule {
                op: Op::WriteAt,
                path: PathMatch::Any,
                action: Action::ShortWrite(7),
                nth: None,
                one_in: 1,
            },
            Rule {
                op: Op::ReadAt,
                path: PathMatch::Any,
                action: Action::ShortRead(11),
                nth: None,
                one_in: 1,
            },
        ],
    )
    .expect("short_fs");
    let mut short_pool = PersistentTabletPool::open(
        short_fs,
        "/v4",
        Arc::clone(&clock),
        TabletPoolConfig::default(),
    )
    .expect("open under short read/write");
    short_pool
        .compact_l1_parts(
            TabletId(1),
            &s2_ids,
            13,
            CompactionPolicy {
                tier: ScopeTier::Large,
                s_max: 4,
                a_max_bps: 50_000,
                samples_max: 100_000,
                t_max_ms: 86_400_000,
            },
        )
        .expect("hash split succeeds despite short reads/writes");
}

#[test]
fn crashfs_enumerates_crash_and_namespace_images_across_checkpoint_split_and_hash_split() {
    let (clock, mut oracle, crash_fs, mut disk) = seed_baseline_cluster();

    // 1) Record every FS step during `sim_step_checkpoint_l0` and test ALL namespace crash images!
    crash_fs.start_recording(128).expect("start rec cp");
    let _ = oracle.sim_step_checkpoint_l0().expect("oracle cp");
    let l0s = disk.sim_step_checkpoint_l0().expect("disk cp");
    let cp_steps = crash_fs.steps();
    assert!(!cp_steps.is_empty());
    for step in &cp_steps {
        for img in step.namespace_images(256).expect("ns images") {
            verify_recovered_matches_oracle(img.recover(), &clock, &oracle);
        }
    }

    // 2) Record every FS step during `sim_step_compact_l0_to_l1` and test ALL namespace crash images!
    crash_fs.start_recording(128).expect("start rec split");
    for id in oracle.l0_part_ids(TabletId(1)).expect("ol0") {
        oracle.sim_step_compact_l0_to_l1(id).expect("osplit");
    }
    disk.sim_step_compact_l0_to_l1(l0s[0].part_id)
        .expect("dsplit");
    let split_steps = crash_fs.steps();
    for step in &split_steps {
        for img in step.namespace_images(256).expect("ns images") {
            verify_recovered_matches_oracle(img.recover(), &clock, &oracle);
        }
    }

    // 3) Record every FS step during `2^k` HashSplit + MANIFEST atomic_replace and test ALL namespace images!
    let s2_ids: Vec<u64> = disk
        .l1_parts(TabletId(1))
        .expect("l1")
        .into_iter()
        .filter(|m| m.scope_id == ScopeId(2))
        .map(|m| m.part_id)
        .collect();
    crash_fs.start_recording(128).expect("start rec hash split");
    disk.compact_l1_parts(
        TabletId(1),
        &s2_ids,
        12,
        CompactionPolicy {
            tier: ScopeTier::Large,
            s_max: 4,
            a_max_bps: 50_000,
            samples_max: 100_000,
            t_max_ms: 86_400_000,
        },
    )
    .expect("hash split");
    let hs_steps = crash_fs.steps();
    let mut total_recovered_images = 0usize;
    for step in &hs_steps {
        for img in step.namespace_images(256).expect("ns images") {
            verify_recovered_matches_oracle(img.recover(), &clock, &oracle);
            total_recovered_images += 1;
        }
    }
    assert!(total_recovered_images >= hs_steps.len());
}

#[test]
fn online_checkpoint_and_split_sync_each_part_once_before_manifest_rename() {
    use hourwing_tablet_store::{OnlineMaintenance, MANIFEST_TEMP_FILENAME};
    use parking_lot::Mutex;

    for v2 in [false, true] {
        let (clock, oracle, fs, mut pool) = seed_baseline_cluster();
        if v2 {
            pool.enable_catalog_v2();
        }
        let disk = Mutex::new(pool);
        let mut worker = OnlineMaintenance::default();
        let root = Path::new("/v4");
        for checkpoint in [true, false] {
            fs.start_recording(128).unwrap();
            let stats = worker.step(&disk).unwrap();
            assert!(stats.manifest_published);
            let steps = fs.steps();
            let rename = steps
                .iter()
                .position(|s| s.op == Op::Rename && s.path == root.join(MANIFEST_TEMP_FILENAME))
                .unwrap();
            let dir_sync = steps[..rename]
                .iter()
                .rposition(|s| s.op == Op::SyncDir && s.path == root)
                .expect("new part names must be durable before root publication");
            assert!(steps[dir_sync + 1..rename]
                .iter()
                .any(|s| { s.op == Op::SyncAll && s.path == root.join(MANIFEST_TEMP_FILENAME) }));
            assert!(steps[rename + 1..]
                .iter()
                .any(|s| s.op == Op::SyncDir && s.path == root));
            let expected: Vec<_> = if checkpoint {
                assert_eq!(stats.checkpoint_parts, 1);
                disk.lock()
                    .l0_part_ids(TabletId(1))
                    .unwrap()
                    .into_iter()
                    .map(hourwing_tablet_store::l0_part_filename)
                    .collect()
            } else {
                assert_eq!(stats.l0_splits, 1);
                disk.lock()
                    .l1_parts(TabletId(1))
                    .unwrap()
                    .into_iter()
                    .map(|p| hourwing_tablet_store::l1_part_filename(p.part_id))
                    .collect()
            };
            assert_eq!(expected.len(), if checkpoint { 1 } else { 2 });
            for file in expected {
                let path = root.join(file);
                let syncs: Vec<_> = steps
                    .iter()
                    .enumerate()
                    .filter_map(|(i, s)| (s.op == Op::SyncAll && s.path == path).then_some(i))
                    .collect();
                assert_eq!(syncs.len(), 1, "unexpected part sync count for {path:?}");
                let write = steps
                    .iter()
                    .rposition(|s| s.op == Op::WriteAt && s.path == path)
                    .unwrap();
                assert!(write < syncs[0] && syncs[0] < dir_sync);
            }
            verify_recovered_matches_oracle(fs.crash_image().recover(), &clock, &oracle);
        }
    }
}

#[test]
fn online_checkpoint_and_compaction_recover_at_each_directory_barrier() {
    use hourwing_tablet_store::{OnlineMaintenance, OnlineMaintenanceStep};
    use parking_lot::Mutex;

    let (clock, oracle, crash_fs, disk) = seed_baseline_cluster();
    let disk = Mutex::new(disk);
    let mut worker = OnlineMaintenance::default();

    for first_step in [true, false] {
        crash_fs
            .start_recording(128)
            .expect("record online maintenance");
        let OnlineMaintenanceStep {
            manifest_published,
            checkpoint_parts,
            wal_segments_unlinked,
            compactions,
            ..
        } = worker.step(&disk).expect("online step");
        assert!(manifest_published);
        if first_step {
            assert_eq!(checkpoint_parts, 1);
            assert!(wal_segments_unlinked > 0);
        } else {
            assert_eq!(compactions, 1);
        }

        let steps = crash_fs.steps();
        assert!(!steps.is_empty());
        for step in &steps {
            for img in step.namespace_images(256).expect("namespace images") {
                verify_recovered_matches_oracle(img.recover(), &clock, &oracle);
            }
        }
    }
    let l0 = disk.lock().l0_part_ids(TabletId(1)).unwrap();
    assert!(l0.is_empty());
}

#[test]
fn online_manifest_preserves_concurrent_writes_and_pinned_reads() {
    exercise_concurrent_online_publication(PublicationCase::Inline);
}

#[test]
fn v2_catalog_replays_definitions_appended_after_capture_and_publishes_them() {
    exercise_concurrent_online_publication(PublicationCase::Segmented);
}

#[test]
fn v2_catalog_replays_concurrent_definitions_with_a_partially_full_l0_batch() {
    exercise_concurrent_online_publication(PublicationCase::PartialBatch);
}

#[test]
fn v2_last_l0_slot_folds_the_checkpoint_and_preserves_concurrent_writes() {
    exercise_concurrent_online_publication(PublicationCase::LastSlot);
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PublicationCase {
    Inline,
    Segmented,
    PartialBatch,
    LastSlot,
}

fn exercise_concurrent_online_publication(case: PublicationCase) {
    use hourwing_faultfs::{DirEntry, Metadata, Open};
    use hourwing_tablet_store::OnlineMaintenance;
    use parking_lot::Mutex;
    use std::io;
    use std::sync::mpsc::{self, Receiver, Sender};
    use std::thread;
    use std::time::Duration;

    struct PauseManifest {
        fs: CrashFs,
        pause: Mutex<Option<(Sender<()>, Receiver<()>)>>,
    }

    impl Fs for PauseManifest {
        type File = <CrashFs as Fs>::File;

        fn open(&self, path: &Path, flags: Open) -> io::Result<Self::File> {
            self.fs.open(path, flags)
        }

        fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
            if to.file_name().is_some_and(|name| name == "MANIFEST") {
                if let Some((reached, resume)) = self.pause.lock().take() {
                    reached.send(()).map_err(io::Error::other)?;
                    resume
                        .recv_timeout(Duration::from_secs(10))
                        .map_err(io::Error::other)?;
                }
            }
            self.fs.rename(from, to)
        }

        fn unlink(&self, path: &Path) -> io::Result<()> {
            self.fs.unlink(path)
        }

        fn mkdir(&self, path: &Path) -> io::Result<()> {
            self.fs.mkdir(path)
        }

        fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntry>> {
            self.fs.read_dir(path)
        }

        fn sync_dir(&self, path: &Path) -> io::Result<()> {
            self.fs.sync_dir(path)
        }

        fn metadata(&self, path: &Path) -> io::Result<Metadata> {
            self.fs.metadata(path)
        }
    }

    let (clock, _, fs, baseline) = seed_baseline_cluster();
    drop(baseline);
    let mut config = TabletPoolConfig::default();
    let segmented = case != PublicationCase::Inline;
    if case == PublicationCase::Segmented {
        // Cover simultaneous L0 unlink and publication even when a new
        // checkpoint arrives on the same turn.
        config.planner_config.max_l0_batch = 1;
    }
    let disk = Mutex::new(
        PersistentTabletPool::open(
            PauseManifest {
                fs: fs.clone(),
                pause: Mutex::new(None),
            },
            "/v4",
            clock.clone(),
            config,
        )
        .unwrap(),
    );
    if segmented {
        disk.lock().enable_catalog_v2();
    }
    let mut worker = OnlineMaintenance::default();
    assert_eq!(worker.step(&disk).unwrap().checkpoint_parts, 1);

    let tid = TabletId(1);
    let epoch = Epoch(1);
    let scope = ScopeId(2);
    let watermark = ReadWatermark::new(epoch, TabletSeq(100));
    let pinned = disk.lock().open_read_view(tid, scope, watermark).unwrap();
    let series = pinned.visible_series()[0].series_id;
    let range = TimeRange::inclusive(8_000, 8_000).unwrap();
    let write = |value: u8, commit: bool| {
        let mut disk = disk.lock();
        let mut definitions = Vec::new();
        let mut samples = vec![(series, 8_000, SampleValue::Float(f64::from(value)))];
        if value == 51 {
            samples.extend((8_001..=8_256).map(|ts| (series, ts, SampleValue::Float(51.0))));
        }
        if segmented && value == 52 {
            let (def, is_new) = disk
                .allocate_series(
                    tid,
                    scope,
                    SlotId(7),
                    vec![CanonicalLabel::new("__name__", "post_cut").unwrap()],
                    OriginSeq::ZERO,
                )
                .unwrap();
            assert!(is_new);
            samples.push((def.series_id, 8_000, SampleValue::Float(520.0)));
            definitions.push(def);
        }
        let outcome = disk.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![TabletWriteSubBatch {
                tablet_id: tid,
                epoch,
                scope_id: scope,
                sub_batch_id: SubBatchId(u128::from(value)),
                payload_sha256: [value; 32],
                series_defs: definitions,
                samples,
                exemplars: Vec::new(),
            }],
        });
        let seq = outcome.results[0].as_ref().unwrap().receipt.tablet_seq;
        if commit {
            disk.advance_committed_seq(tid, epoch, seq).unwrap();
        }
        seq
    };
    let mut history = Vec::new();
    let pinned_batch = if case == PublicationCase::LastSlot {
        // Drain the two-scope seed, then overwrite one historical point
        // in three small checkpoints. The fourth must never reach disk as L0.
        assert_eq!(worker.step(&disk).unwrap().l0_splits, 1);
        for value in 48..=50 {
            history.push((write(value, true), value));
            assert_eq!(worker.step(&disk).unwrap().compactions, 0);
        }
        assert_eq!(disk.lock().l0_part_ids(tid).unwrap().len(), 3);
        Some(disk.lock().open_read_view(tid, scope, watermark).unwrap())
    } else {
        None
    };
    let covered = write(51, true);
    let before_fold = pinned_batch.as_ref().map(|_| {
        history.push((covered, 51));
        let image = fs.crash_image().recover();
        fs.start_recording(128).unwrap();
        image
    });
    let staged_range = TimeRange::inclusive(8_000, 8_256).unwrap();
    let pinned_staging = disk
        .lock()
        .open_selected_read_view(tid, scope, watermark, &[staged_range])
        .unwrap();
    let (reached, ready) = mpsc::channel();
    let (resume, release) = mpsc::channel();
    *disk.lock().fs().pause.lock() = Some((reached, release));

    let (committed, durable) = thread::scope(|threads| {
        let step = threads.spawn(|| worker.step(&disk).unwrap());
        ready.recv_timeout(Duration::from_secs(10)).unwrap();

        // These frames land after the manifest's captured LSN, before its atomic replacement.
        let committed = write(52, true);
        let durable = write(53, false);
        let live = disk.lock().open_read_view(tid, scope, watermark).unwrap();
        let rows = live.query_series_samples(series, range).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].value, SampleValue::Float(52.0));

        resume.send(()).unwrap();
        let step = step.join().unwrap();
        assert!(step.manifest_published);
        assert_eq!(step.checkpoint_parts, 1);
        assert_eq!(step.checkpoint_rows, 257);
        assert_eq!(
            step.compactions,
            usize::from(case != PublicationCase::PartialBatch)
        );
        if case == PublicationCase::LastSlot {
            assert_eq!(step.l0_splits, 1);
        }
        (committed, durable)
    });
    {
        let disk = disk.lock();
        let fence = disk.tablet_fence_state(tid).unwrap();
        assert_eq!(fence.checkpoint_cut_seq, covered);
        assert_eq!(fence.committed_seq, committed);
        assert_eq!(fence.durable_seq, durable);
        assert_eq!(disk.maintenance_backlog().0, if segmented { 3 } else { 2 });
    }
    let mut pinned_staging_rows = Vec::new();
    pinned_staging
        .visit_series(
            &[staged_range],
            |def, selected| {
                if def.series_id == series {
                    selected.push(staged_range);
                }
            },
            |error| error,
            |_, rows| {
                pinned_staging_rows.extend(rows);
                Ok(())
            },
        )
        .unwrap();
    assert!(pinned_staging_rows
        .iter()
        .map(|row| row.timestamp_ms)
        .eq(8_000..=8_256));
    assert!(pinned_staging_rows
        .iter()
        .all(|row| row.value == SampleValue::Float(51.0)));
    assert!(pinned
        .query_series_samples(series, range)
        .unwrap()
        .is_empty());
    let pinned_rows = pinned
        .query_series_samples(series, TimeRange::inclusive(0, 3_000).unwrap())
        .unwrap();
    assert!(
        !pinned_rows.is_empty(),
        "the old L0 reader survives publication"
    );
    drop(pinned);
    if let (Some(old), Some(before)) = (pinned_batch, before_fold) {
        assert!(disk.lock().l0_part_ids(tid).unwrap().is_empty());
        assert_eq!(
            old.query_series_samples(series, range).unwrap()[0].value,
            SampleValue::Float(50.0)
        );
        let steps = fs.steps();
        let mut syncs = steps
            .iter()
            .filter(|s| s.op == Op::SyncAll && s.path.extension().is_some_and(|ext| ext == "part"));
        let output = &syncs.next().expect("one synced L1").path;
        assert!(syncs.next().is_none());
        assert!(output
            .file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with("l1-"));
        assert!(steps
            .iter()
            .filter(|s| s.op == Op::WriteAt && s.path.extension().is_some_and(|ext| ext == "part"))
            .all(|s| &s.path == output));

        // Repeat the same turn from its pre-publication image, failing the
        // new L1's first sync. The old three L0s and WAL must still suffice.
        let rule = Rule::once(
            Op::SyncAll,
            PathMatch::Exact(output.clone()),
            Action::SyncFailure,
        );
        let faulty = FaultFs::new(before.clone(), 1, vec![rule]).unwrap();
        let failed = Mutex::new(
            PersistentTabletPool::open(faulty.clone(), "/v4", clock.clone(), config).unwrap(),
        );
        assert!(matches!(
            OnlineMaintenance::default().step(&failed),
            Err(ContractError::StorageIo(_))
        ));
        assert_eq!(faulty.faults().len(), 1);
        drop(failed);
        let replay = PersistentTabletPool::open(
            before.crash_image().recover(),
            "/v4",
            clock.clone(),
            config,
        )
        .unwrap();
        assert_eq!(replay.l0_part_ids(tid).unwrap().len(), 3);
        assert_eq!(
            replay.tablet_fence_state(tid).unwrap().checkpoint_cut_seq,
            history[2].0
        );
        let replayed = replay.open_read_view(tid, scope, watermark).unwrap();
        assert_eq!(
            replayed.query_series_samples(series, range).unwrap()[0].value,
            SampleValue::Float(51.0)
        );
    }
    drop(disk);

    let fs = if case == PublicationCase::LastSlot {
        fs.crash_image().recover()
    } else {
        fs
    };
    let mut recovered = PersistentTabletPool::open(
        fs.clone(),
        "/v4",
        clock.clone(),
        TabletPoolConfig::default(),
    )
    .unwrap();
    let fence = recovered.tablet_fence_state(tid).unwrap();
    assert_eq!(fence.checkpoint_cut_seq, covered);
    assert_eq!(fence.committed_seq, committed);
    assert_eq!(fence.durable_seq, durable);
    for (seq, value) in history {
        let old = recovered
            .open_read_view(tid, scope, ReadWatermark::new(epoch, seq))
            .unwrap();
        assert_eq!(
            old.query_series_samples(series, range).unwrap()[0].value,
            SampleValue::Float(f64::from(value))
        );
    }
    let view = recovered.open_read_view(tid, scope, watermark).unwrap();
    assert_eq!(
        view.query_series_samples(series, range).unwrap()[0].value,
        SampleValue::Float(52.0)
    );
    recovered
        .advance_committed_seq(tid, epoch, durable)
        .unwrap();
    let view = recovered.open_read_view(tid, scope, watermark).unwrap();
    assert_eq!(
        view.query_series_samples(series, range).unwrap()[0].value,
        SampleValue::Float(53.0)
    );

    if segmented {
        let late = view
            .visible_series()
            .into_iter()
            .find(|def| {
                def.canonical_labels
                    .iter()
                    .any(|label| label.value == "post_cut")
            })
            .expect("post-capture definition is present after WAL replay");
        assert_eq!(
            view.query_series_samples(late.series_id, range).unwrap()[0].value,
            SampleValue::Float(520.0)
        );
        drop(view);
        let recovered = Mutex::new(recovered);
        let step = OnlineMaintenance::default().step(&recovered).unwrap();
        assert!(step.manifest_published && step.wal_segments_unlinked > 0);
        drop(recovered);
        let reopened =
            PersistentTabletPool::open(fs, "/v4", clock, TabletPoolConfig::default()).unwrap();
        let view = reopened.open_read_view(tid, scope, watermark).unwrap();
        assert_eq!(
            view.query_series_samples(late.series_id, range).unwrap()[0].value,
            SampleValue::Float(520.0)
        );
    }
}

#[test]
fn online_l1_merges_while_every_visit_produces_a_new_l0() {
    use hourwing_tablet_store::OnlineMaintenance;
    use parking_lot::Mutex;

    let (_, _, _, disk) = seed_baseline_cluster();
    let disk = Mutex::new(disk);
    let mut worker = OnlineMaintenance::default();
    let tid = TabletId(1);
    let epoch = Epoch(1);
    let scope = ScopeId(42);
    let (def, is_new) = disk
        .lock()
        .allocate_series(
            tid,
            scope,
            SlotId(7),
            vec![CanonicalLabel::new("__name__", "hot").unwrap()],
            OriginSeq::ZERO,
        )
        .unwrap();
    assert!(is_new);
    let mut first_l1 = None;
    let mut merged = false;
    let mut reported_merges = 0;
    for value in 1..=12u64 {
        {
            let mut disk = disk.lock();
            let outcome = disk.submit_node_write_batch(NodeWriteBatch {
                sub_batches: vec![TabletWriteSubBatch {
                    tablet_id: tid,
                    epoch,
                    scope_id: scope,
                    sub_batch_id: SubBatchId(u128::from(1_000 + value)),
                    payload_sha256: [value as u8; 32],
                    series_defs: if value == 1 {
                        vec![def.clone()]
                    } else {
                        Vec::new()
                    },
                    samples: vec![(
                        def.series_id,
                        value as i64,
                        SampleValue::Float(value as f64),
                    )],
                    exemplars: Vec::new(),
                }],
            });
            let seq = outcome.results[0].as_ref().unwrap().receipt.tablet_seq;
            disk.advance_committed_seq(tid, epoch, seq).unwrap();
        }

        let step = worker.step(&disk).unwrap();
        assert!(step.manifest_published);
        assert_eq!(step.checkpoint_parts, 1);
        assert!(step.compactions <= 1);
        reported_merges += step.l1_merges;
        let disk = disk.lock();
        assert!(disk.l0_part_ids(tid).unwrap().len() <= 2);
        let l1 = disk.l1_parts(tid).unwrap();
        for part in l1.iter().filter(|p| p.scope_id == scope) {
            if part.level == 1 {
                first_l1.get_or_insert(part.part_id);
            } else {
                merged = true;
                assert!(l1.iter().all(|p| Some(p.part_id) != first_l1));
            }
        }
    }
    assert!(reported_merges > 0);
    assert!(
        merged,
        "hot tablet must actually replace L1 inputs while L0 keeps arriving"
    );

    let view = disk
        .lock()
        .open_read_view(tid, scope, ReadWatermark::new(epoch, TabletSeq(100)))
        .unwrap();
    let rows = view
        .query_series_samples(def.series_id, TimeRange::inclusive(1, 12).unwrap())
        .unwrap();
    assert_eq!(rows.len(), 12);
    for (index, row) in rows.iter().enumerate() {
        assert_eq!(row.timestamp_ms, index as i64 + 1);
        assert_eq!(row.value, SampleValue::Float(index as f64 + 1.0));
    }
}

#[test]
fn small_checkpoints_bound_two_scopes_and_drain_after_writes_stop() {
    check_small_checkpoints(2);
}

#[test]
fn small_checkpoints_bound_four_scopes_and_drain_after_writes_stop() {
    check_small_checkpoints(4);
}

fn check_small_checkpoints(scope_count: u32) {
    use hourwing_faultfs::CrashLimits;
    use hourwing_tablet_store::{plan_next_compaction, OnlineMaintenance};
    use parking_lot::Mutex;

    const ROUNDS: u64 = 300;
    const PERIOD_MS: u64 = 15_000;
    let tid = TabletId(1);
    let epoch = Epoch(1);
    let slots = SlotRange::new(0, 63).unwrap();
    // CrashFs keeps retired inodes for open readers. Bound the retry history
    // so this exercises the compaction scheduler with small manifests.
    let fs = CrashFs::with_limits(CrashLimits {
        max_nodes: 4096,
        max_total_bytes: 16 << 20,
        ..Default::default()
    });
    let clock = Arc::new(SimClock::default());
    let cfg = TabletPoolConfig {
        ledger_config: RetryLedgerConfig {
            max_entries: 32,
            ..Default::default()
        },
        ..Default::default()
    };
    let mut pool = PersistentTabletPool::open(fs.clone(), "/small", clock.clone(), cfg).unwrap();
    pool.register_tablet(TabletRegistration::standard(
        ScopeGroupId::SHARED,
        tid,
        slots,
        epoch,
        TabletRole::Primary,
        CoverageManifest::new_full(ScopeGroupId::SHARED, tid, slots, epoch),
    ))
    .unwrap();
    let defs: Vec<_> = (2..2 + scope_count)
        .map(|scope| {
            pool.allocate_series(
                tid,
                ScopeId(scope),
                SlotId(0),
                vec![CanonicalLabel::new("__name__", "tiny").unwrap()],
                OriginSeq::ZERO,
            )
            .unwrap()
            .0
        })
        .collect();
    let disk = Mutex::new(pool);
    let mut worker = OnlineMaintenance::default();
    let mut max_files = 0;
    let mut merged_by_sixty = true;
    for round in 1..=ROUNDS {
        clock.advance_ns(PERIOD_MS * 1_000_000);
        let now_ms = (round * PERIOD_MS) as i64;
        let sub_batches = defs
            .iter()
            .map(|def| TabletWriteSubBatch {
                tablet_id: tid,
                epoch,
                scope_id: def.scope_id,
                sub_batch_id: SubBatchId(u128::from(round)),
                payload_sha256: [round as u8; 32],
                series_defs: (round == 1).then(|| def.clone()).into_iter().collect(),
                samples: vec![(def.series_id, now_ms, SampleValue::Float(round as f64))],
                exemplars: Vec::new(),
            })
            .collect();
        {
            let mut pool = disk.lock();
            let out = pool.submit_node_write_batch(NodeWriteBatch { sub_batches });
            assert!(out.results.iter().all(|r| r.is_ok()), "{:?}", out.results);
            let seq = out
                .results
                .last()
                .unwrap()
                .as_ref()
                .unwrap()
                .receipt
                .tablet_seq;
            pool.advance_committed_seq(tid, epoch, seq).unwrap();
        }
        let step = worker.step_at_wall_ms(&disk, now_ms).unwrap();
        assert_eq!(step.checkpoint_rows, defs.len());
        assert_eq!(step.checkpoint_parts, 1);
        assert!(step.compactions <= 1);
        let pool = disk.lock();
        assert!(pool.l0_part_ids(tid).unwrap().len() <= 4);
        let parts = pool.l1_parts(tid).unwrap();
        if round % 100 == 0 {
            let counts: Vec<_> = defs
                .iter()
                .map(|def| parts.iter().filter(|p| p.scope_id == def.scope_id).count())
                .collect();
            eprintln!("round {round}, L1+ file counts {counts:?}");
        }
        for def in &defs {
            let scope = def.scope_id;
            let count = parts.iter().filter(|p| p.scope_id == scope).count();
            max_files = max_files.max(count);
            if round == 60 {
                merged_by_sixty &= parts.iter().any(|p| p.scope_id == scope && p.level > 1);
            }
        }
    }
    assert!(
        max_files <= 2 * cfg.planner_config.max_parts_per_scope,
        "one scope accumulated {max_files} files"
    );
    assert!(merged_by_sixty, "a scope did not merge within 60 turns");

    // Quiescence means no legal merge remains. Uneven historical runs can
    // legitimately stay separate under the rewrite amplification guard.
    let now_ms = (ROUNDS * PERIOD_MS) as i64;
    let drained = (0..128).any(|_| {
        let step = worker.step_at_wall_ms(&disk, now_ms).unwrap();
        !step.busy && step.compactions == 0 && !step.manifest_published
    });
    assert!(
        drained,
        "{scope_count} scopes did not drain after writes stopped"
    );
    drop(disk);
    let recovered =
        PersistentTabletPool::open(fs.crash_image().recover(), "/small", clock, cfg).unwrap();
    assert!(recovered.l0_part_ids(tid).unwrap().is_empty());
    let parts = recovered.l1_parts(tid).unwrap();
    assert!(plan_next_compaction(
        &[],
        &parts,
        recovered.tier_classifier(),
        None,
        cfg.planner_config,
    )
    .unwrap()
    .is_none());
    let wm = ReadWatermark::new(epoch, TabletSeq(ROUNDS * u64::from(scope_count)));
    for def in &defs {
        let count = parts.iter().filter(|p| p.scope_id == def.scope_id).count();
        assert!(count <= cfg.planner_config.max_parts_per_scope);
        let view = recovered.open_read_view(tid, def.scope_id, wm).unwrap();
        let rows = view
            .query_series_samples(def.series_id, CoverageManifest::ALL_TIME)
            .unwrap();
        assert_eq!(rows.len(), ROUNDS as usize);
        for (i, row) in rows.into_iter().enumerate() {
            assert_eq!(row.timestamp_ms, (i as i64 + 1) * PERIOD_MS as i64);
            assert_eq!(row.value, SampleValue::Float((i + 1) as f64));
        }
    }
}

#[test]
fn v2_conversion_root_rename_failure_preserves_v1_definitions_and_parts() {
    use hourwing_tablet_store::{OnlineMaintenance, MANIFEST_TEMP_FILENAME};
    use parking_lot::Mutex;

    let (clock, oracle, fs, mut disk) = seed_baseline_cluster();
    disk.sim_step_checkpoint_l0().unwrap();
    let v1_seq = disk.manifest_seq();
    drop(disk);

    let fault_fs = FaultFs::new(
        fs.clone(),
        7,
        vec![Rule::once(
            Op::Rename,
            PathMatch::Exact(Path::new("/v4").join(MANIFEST_TEMP_FILENAME)),
            Action::Eio,
        )],
    )
    .unwrap();
    let mut disk =
        PersistentTabletPool::open(fault_fs, "/v4", clock.clone(), TabletPoolConfig::default())
            .unwrap();
    disk.enable_catalog_v2();
    let disk = Mutex::new(disk);
    assert!(OnlineMaintenance::default().step(&disk).is_err());
    assert!(disk.lock().is_poisoned());
    assert_eq!(disk.lock().manifest_seq(), v1_seq);
    drop(disk);
    verify_recovered_matches_oracle(fs.crash_image().recover(), &clock, &oracle);

    let mut disk = PersistentTabletPool::open(
        fs.clone(),
        "/v4",
        clock.clone(),
        TabletPoolConfig::default(),
    )
    .unwrap();
    disk.enable_catalog_v2();
    let disk = Mutex::new(disk);
    assert!(
        OnlineMaintenance::default()
            .step(&disk)
            .unwrap()
            .manifest_published
    );
    assert_eq!(disk.lock().manifest_seq(), v1_seq + 1);
    drop(disk);
    verify_recovered_matches_oracle(fs.crash_image().recover(), &clock, &oracle);
}

#[test]
fn v2_sync_slice_install_and_tablet_removal_survive_reopen() {
    use hourwing_tablet_contract::{LogicalSliceSelector, NodeId, SeqRange};

    let (clock, _, _, source) = seed_baseline_cluster();
    let fs = CrashFs::new();
    let slots = SlotRange::new(0, 127).unwrap();
    let tid = TabletId(1);
    let epoch = Epoch(1);
    let group = ScopeGroupId::SHARED;
    let committed = source.tablet_fence_state(tid).unwrap().committed_seq;
    let time = TimeRange::inclusive(0, 10_000).unwrap();
    let selector = LogicalSliceSelector {
        scope_group: group,
        tablet_id: tid,
        slot_range: slots,
        scope_filter: None,
        seq_range: SeqRange::new(TabletSeq::FIRST, committed).unwrap(),
        time_range: time,
    };
    let (header, chunks) = source.export_logical_slice(&selector).unwrap();
    let mut target = PersistentTabletPool::open(
        fs.clone(),
        "/learner",
        clock.clone(),
        TabletPoolConfig::default(),
    )
    .unwrap();
    target.enable_catalog_v2();
    target
        .register_tablet(TabletRegistration::standard(
            group,
            tid,
            slots,
            epoch,
            TabletRole::Learner,
            CoverageManifest::new_enrolling_with_backfill(
                group,
                tid,
                slots,
                epoch,
                committed,
                Some(time),
                NodeId(1),
            )
            .unwrap(),
        ))
        .unwrap();
    target.install_logical_slice(&header, &chunks).unwrap();
    target.promote_learner_to_secondary(tid, Epoch(2)).unwrap();
    drop(target);

    let mut target = PersistentTabletPool::open(
        fs.clone(),
        "/learner",
        clock.clone(),
        TabletPoolConfig::default(),
    )
    .unwrap();
    let old = source
        .open_read_view(tid, ScopeId(2), ReadWatermark::new(epoch, committed))
        .unwrap();
    let cold = target
        .open_read_view(tid, ScopeId(2), ReadWatermark::new(Epoch(2), committed))
        .unwrap();
    assert_eq!(old.visible_series(), cold.visible_series());
    for definition in old.visible_series() {
        assert_eq!(
            old.query_series_samples(definition.series_id, time)
                .unwrap(),
            cold.query_series_samples(definition.series_id, time)
                .unwrap(),
        );
    }
    drop(cold);
    target.remove_tablet(tid).unwrap();
    drop(target);
    let reopened =
        PersistentTabletPool::open(fs, "/learner", clock, TabletPoolConfig::default()).unwrap();
    assert!(reopened.tablet_ids().is_empty());
}
