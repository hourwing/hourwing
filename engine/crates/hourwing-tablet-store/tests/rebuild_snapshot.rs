// SPDX-License-Identifier: Apache-2.0

use hourwing_faultfs::CrashFs;
use hourwing_tablet_contract::{
    CanonicalLabel, CommittedReadView, ContractError, CoverageManifest, Epoch, NodeReplicateBatch,
    NodeWriteBatch, OriginSeq, ReadWatermark, SampleValue, ScopeGroupId, ScopeId, SeriesDef,
    SeriesId, SimClock, SimStepEngine, SlotId, SlotRange, SubBatchId, TabletId, TabletRegistration,
    TabletReplicateFrame, TabletRole, TabletSeq, TabletStorageEngine, TabletWriteSubBatch,
    TimeRange, TimedSample,
};
use hourwing_tablet_store::{PersistentTabletPool, TabletPoolConfig};
use std::sync::Arc;

type Pool = PersistentTabletPool<CrashFs, SimClock>;
const T: TabletId = TabletId(4);
const OLD: Epoch = Epoch(1);
const NEW: Epoch = Epoch(2);
const GROUP: ScopeGroupId = ScopeGroupId::SHARED;
const SCOPE: ScopeId = ScopeId(7);

fn open(fs: CrashFs, clock: &Arc<SimClock>) -> Pool {
    Pool::open(fs, "/store", clock.clone(), TabletPoolConfig::default()).unwrap()
}

fn register(pool: &mut Pool, role: TabletRole) {
    let slots = SlotRange::new(0, 7).unwrap();
    pool.register_tablet(TabletRegistration::standard(
        GROUP,
        T,
        slots,
        OLD,
        role,
        CoverageManifest::new_full(GROUP, T, slots, OLD),
    ))
    .unwrap();
}

fn def(scope: ScopeId, local: u64, name: &str, seq: u64) -> SeriesDef {
    SeriesDef::new(
        scope,
        SeriesId::encode(SlotId(1), local).unwrap(),
        vec![CanonicalLabel::new("__name__", name).unwrap()],
        OriginSeq::new(OLD, TabletSeq(seq), 0),
    )
    .unwrap()
}

fn frame(
    seq: u64,
    epoch: Epoch,
    series: &SeriesDef,
    define: bool,
    sample: bool,
) -> TabletReplicateFrame {
    TabletReplicateFrame {
        tablet_id: T,
        epoch,
        tablet_seq: TabletSeq(seq),
        scope_id: series.scope_id,
        sub_batch_id: SubBatchId(u128::from(seq)),
        payload_sha256: [seq as u8; 32],
        inline_series_defs: if define {
            vec![series.clone()]
        } else {
            Vec::new()
        },
        samples: if sample {
            vec![TimedSample {
                series_id: series.series_id,
                timestamp_ms: 1000,
                start_timestamp_ms: 100 + seq as i64,
                value: SampleValue::Float(seq as f64),
                origin: OriginSeq::new(epoch, TabletSeq(seq), 0),
            }]
        } else {
            Vec::new()
        },
        piggybacked_committed_seq: TabletSeq(seq - 1),
    }
}

fn apply(pool: &mut Pool, frame: TabletReplicateFrame) {
    pool.apply_node_replicate_batch(NodeReplicateBatch {
        frames: vec![frame],
    })
    .results
    .remove(0)
    .unwrap();
}

fn rows(pool: &Pool, series: &SeriesDef, cut: u64) -> Vec<TimedSample> {
    let view = pool
        .open_read_view(T, series.scope_id, ReadWatermark::new(NEW, TabletSeq(cut)))
        .unwrap();
    view.query_series_samples(
        series.series_id,
        TimeRange::inclusive(i64::MIN, i64::MAX).unwrap(),
    )
    .unwrap()
}

fn write_retry(frame: &TabletReplicateFrame, epoch: Epoch) -> NodeWriteBatch {
    NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: T,
            epoch,
            scope_id: frame.scope_id,
            sub_batch_id: frame.sub_batch_id,
            payload_sha256: frame.payload_sha256,
            series_defs: frame.inline_series_defs.clone(),
            samples: frame
                .samples
                .iter()
                .map(|s| (s.series_id, s.timestamp_ms, s.value.clone()))
                .collect(),
        }],
    }
}

#[test]
fn surviving_secondary_rebuilds_all_tiers_then_retries_across_two_promotions_and_restart() {
    let clock = Arc::new(SimClock::new(0));
    let donor_fs = CrashFs::new();
    let mut donor = open(donor_fs.clone(), &clock);
    donor.enable_catalog_v2();
    register(&mut donor, TabletRole::Secondary);
    let a = def(SCOPE, 1, "a", 1);
    let b = def(ScopeId(8), 2, "b", 2);
    let unused = def(SCOPE, 3, "definition_only", 3);
    let first = frame(1, OLD, &a, true, true);
    apply(&mut donor, first.clone());
    let l0 = donor.sim_step_checkpoint_l0().unwrap();
    donor.sim_step_compact_l0_to_l1(l0[0].part_id).unwrap();
    apply(&mut donor, frame(2, OLD, &b, true, true));
    donor.sim_step_checkpoint_l0().unwrap();
    apply(&mut donor, frame(3, OLD, &unused, true, false));
    let last = frame(4, OLD, &a, false, true);
    apply(&mut donor, last.clone());
    assert_eq!(
        donor.tablet_fence_state(T).unwrap().committed_seq,
        TabletSeq(3)
    );
    assert_eq!(donor.promote_rebuild_primary(T, NEW).unwrap(), TabletSeq(4));
    let donor = open(donor_fs.crash_image().recover(), &clock);
    clock.advance_ms(500_000);
    let bytes = donor.export_rebuild_snapshot(T, NEW).unwrap();

    let target_clock = Arc::new(SimClock::new(0));
    let target_fs = CrashFs::new();
    let mut target = open(target_fs.clone(), &target_clock);
    target.enable_catalog_v2();
    assert!(target
        .install_rebuild_snapshot(TabletId(1), NEW, &bytes)
        .is_err());
    assert!(target.install_rebuild_snapshot(T, OLD, &bytes).is_err());
    let mut damaged = bytes.clone();
    damaged[14] ^= 1;
    assert!(target.install_rebuild_snapshot(T, NEW, &damaged).is_err());
    assert!(target.tablet_ids().is_empty());

    assert_eq!(
        target.install_rebuild_snapshot(T, NEW, &bytes).unwrap(),
        TabletSeq(4)
    );
    assert_eq!(
        target.tablet_coverage(T).unwrap(),
        donor.tablet_coverage(T).unwrap()
    );
    assert_eq!(
        target.tablet_fence_state(T).unwrap().lineage,
        donor.tablet_fence_state(T).unwrap().lineage
    );
    assert_eq!(rows(&target, &a, 1), first.samples);
    assert_eq!(rows(&target, &a, 4), last.samples);
    assert_eq!(rows(&target, &b, 4), frame(2, OLD, &b, true, true).samples);
    assert!(target
        .open_read_view(T, SCOPE, ReadWatermark::new(NEW, TabletSeq(4)))
        .unwrap()
        .visible_series()
        .contains(&unused));
    assert!(target
        .apply_node_replicate_batch(NodeReplicateBatch {
            frames: vec![last.clone()]
        })
        .results[0]
        .is_err());
    apply(&mut target, frame(5, NEW, &a, false, true));
    let mut target = open(target_fs.crash_image().recover(), &target_clock);
    assert_eq!(
        target.install_rebuild_snapshot(T, NEW, &bytes).unwrap(),
        TabletSeq(4)
    );
    assert_eq!(
        target.tablet_fence_state(T).unwrap().durable_seq,
        TabletSeq(5)
    );
    assert_eq!(target.installed_rebuild_cut(T, NEW), Some(TabletSeq(4)));
    assert_eq!(
        target.promote_rebuild_primary(T, Epoch(3)).unwrap(),
        TabletSeq(5)
    );
    assert!(target.install_rebuild_snapshot(T, NEW, &bytes).is_err());
    assert!(target
        .submit_node_write_batch(write_retry(&last, NEW))
        .results[0]
        .is_err());

    assert!(target.is_durable_retry(T, SCOPE, last.sub_batch_id, &last.payload_sha256, Epoch(3)));
    assert!(!target.is_durable_retry(T, SCOPE, last.sub_batch_id, &last.payload_sha256, NEW));
    assert!(!target.is_durable_retry(T, SCOPE, last.sub_batch_id, &[55; 32], Epoch(3)));
    let retry = write_retry(&last, Epoch(3));
    let receipt = target
        .submit_node_write_batch_with_starts(retry.clone(), &[vec![104]])
        .results
        .remove(0)
        .unwrap();
    assert!(receipt.deduplicated_from_ledger);
    assert_eq!(
        (receipt.receipt.epoch, receipt.receipt.tablet_seq),
        (OLD, TabletSeq(4))
    );
    let mut different = retry.clone();
    different.sub_batches[0].payload_sha256 = [55; 32];
    assert!(matches!(
        target.submit_node_write_batch(different).results[0],
        Err(ContractError::PayloadDigestMismatch(_))
    ));
    assert_eq!(
        target.tablet_fence_state(T).unwrap().durable_seq,
        TabletSeq(5)
    );
    let (next, _) = target
        .allocate_series(
            T,
            SCOPE,
            SlotId(1),
            vec![CanonicalLabel::new("__name__", "next").unwrap()],
            OriginSeq::ZERO,
        )
        .unwrap();
    assert_eq!(next.series_id.local(), 4);
    target_clock.advance_ms(100_000);
    assert!(
        !target
            .submit_node_write_batch(retry)
            .results
            .remove(0)
            .unwrap()
            .deduplicated_from_ledger
    );
}

#[test]
fn surviving_primary_rolls_forward_lost_reply_and_rejects_late_snapshot() {
    let clock = Arc::new(SimClock::new(0));
    let fs = CrashFs::new();
    let mut donor = open(fs.clone(), &clock);
    register(&mut donor, TabletRole::Primary);
    let a = def(SCOPE, 1, "pending", 1);
    let write = write_retry(&frame(1, OLD, &a, true, true), OLD);
    donor
        .submit_node_write_batch(write)
        .results
        .remove(0)
        .unwrap();
    assert_eq!(
        donor.tablet_fence_state(T).unwrap().committed_seq,
        TabletSeq::ZERO
    );
    assert!(donor.export_rebuild_snapshot(T, OLD).is_err());
    assert_eq!(donor.promote_rebuild_primary(T, NEW).unwrap(), TabletSeq(1));
    let mut donor = open(fs.crash_image().recover(), &clock);
    assert_eq!(donor.promote_rebuild_primary(T, NEW).unwrap(), TabletSeq(1));
    let bytes = donor.export_rebuild_snapshot(T, NEW).unwrap();
    let mut target = open(CrashFs::new(), &clock);
    target.install_rebuild_snapshot(T, NEW, &bytes).unwrap();
    assert_eq!(rows(&target, &a, 1).len(), 1);
    assert!(!target.is_durable_retry(T, SCOPE, SubBatchId(1), &[1; 32], NEW));
    clock.advance_ms(2);
    let reexport = donor.export_rebuild_snapshot(T, NEW).unwrap();
    assert_ne!(bytes, reexport);
    assert!(target.install_rebuild_snapshot(T, NEW, &reexport).is_err());
    assert_eq!(target.installed_rebuild_cut(T, NEW), Some(TabletSeq(1)));
    target.fence_tablet(T, Epoch(3)).unwrap();
    assert!(target.install_rebuild_snapshot(T, NEW, &bytes).is_err());
    assert!(target.installed_rebuild_cut(T, NEW).is_none());
}

#[test]
fn failed_rebuild_part_write_sets_the_public_poison_flag() {
    let clock = Arc::new(SimClock::new(1_000));
    let mut source = open(CrashFs::new(), &clock);
    register(&mut source, TabletRole::Secondary);
    apply(
        &mut source,
        frame(1, OLD, &def(SCOPE, 1, "fresh", 1), true, true),
    );
    source.promote_rebuild_primary(T, NEW).unwrap();
    let image = source.export_rebuild_snapshot(T, NEW).unwrap();

    let fs = CrashFs::new();
    let mut target = open(fs.clone(), &clock);
    let flag = target.poisoned_handle();
    assert!(!flag.load(std::sync::atomic::Ordering::Acquire));
    fs.set_limits(hourwing_faultfs::CrashLimits {
        max_file_bytes: 1,
        ..Default::default()
    });
    assert!(target.install_rebuild_snapshot(T, NEW, &image).is_err());
    assert!(target.is_poisoned());
    assert!(flag.load(std::sync::atomic::Ordering::Acquire));
}

#[test]
fn empty_snapshot_replaces_stale_disk_at_one_manifest_barrier() {
    check_install_crashes(false);
}

#[test]
fn v2_replaces_old_catalog_rows_and_ledger_together_at_every_directory_barrier() {
    check_install_crashes(true);
}

fn check_install_crashes(nonempty: bool) {
    let clock = Arc::new(SimClock::new(0));
    let mut donor = open(CrashFs::new(), &clock);
    register(&mut donor, TabletRole::Secondary);
    let fresh = def(ScopeId(2), 2, "fresh", 1);
    let expected = frame(1, OLD, &fresh, true, true);
    if nonempty {
        apply(&mut donor, expected.clone());
    }
    let cut = donor.promote_rebuild_primary(T, NEW).unwrap();
    let bytes = donor.export_rebuild_snapshot(T, NEW).unwrap();
    let fs = CrashFs::new();
    let mut target = open(fs.clone(), &clock);
    if nonempty {
        target.enable_catalog_v2();
    }
    register(&mut target, TabletRole::Secondary);
    let stale = def(SCOPE, 1, "stale", 1);
    apply(&mut target, frame(1, OLD, &stale, true, true));
    target.advance_committed_seq(T, OLD, TabletSeq(1)).unwrap();
    target.sim_step_checkpoint_l0().unwrap();
    fs.start_recording(128).unwrap();
    assert_eq!(
        target.install_rebuild_snapshot(T, NEW, &bytes).unwrap(),
        cut
    );
    let mut epochs = std::collections::BTreeSet::new();
    for step in fs.steps() {
        for image in step.namespace_images(256).unwrap() {
            let recovered = open(image.recover(), &clock);
            let fence = recovered.tablet_fence_state(T).unwrap();
            epochs.insert(fence.installed_epoch);
            let ledger = recovered.export_portable_retry_ledger(T).unwrap();
            if fence.installed_epoch == OLD {
                assert_eq!(rows(&recovered, &stale, 1).len(), 1);
                assert!(rows(&recovered, &fresh, 1).is_empty());
                assert_eq!(ledger.len(), 1);
                assert_eq!(ledger[0].key.scope_id, SCOPE);
                assert_eq!(fence.committed_seq, TabletSeq(1));
                assert_eq!(recovered.installed_rebuild_cut(T, NEW), None);
            } else {
                assert_eq!(fence.installed_epoch, NEW);
                assert!(rows(&recovered, &stale, 1).is_empty());
                let view = recovered
                    .open_read_view(T, SCOPE, ReadWatermark::new(NEW, cut))
                    .unwrap();
                assert!(view.visible_series().is_empty());
                assert_eq!(ledger, donor.export_portable_retry_ledger(T).unwrap());
                if nonempty {
                    assert_eq!(rows(&recovered, &fresh, 1), expected.samples);
                }
                assert_eq!(fence.durable_seq, cut);
                assert_eq!(recovered.installed_rebuild_cut(T, NEW), Some(cut));
            }
        }
    }
    assert_eq!(epochs, std::collections::BTreeSet::from([OLD, NEW]));
    apply(
        &mut target,
        frame(
            cut.0 + 1,
            NEW,
            &def(SCOPE, 1, "replacement", cut.0 + 1),
            true,
            true,
        ),
    );
}

#[test]
fn quota_probe_accepts_an_inherited_retry_only_after_commit() {
    let clock = Arc::new(SimClock::new(0));
    let mut donor = open(CrashFs::new(), &clock);
    register(&mut donor, TabletRole::Primary);
    let input = frame(1, OLD, &def(SCOPE, 1, "pending", 1), true, true);
    donor
        .submit_node_write_batch(write_retry(&input, OLD))
        .results
        .remove(0)
        .unwrap();
    let replay = |pool: &mut Pool, epoch| {
        pool.is_durable_retry(T, SCOPE, input.sub_batch_id, &input.payload_sha256, epoch)
    };
    assert!(replay(&mut donor, OLD));
    donor.advance_incumbent_epoch(T, NEW).unwrap();
    assert!(!replay(&mut donor, NEW));
    donor.advance_committed_seq(T, NEW, TabletSeq(1)).unwrap();
    assert!(replay(&mut donor, NEW));
    donor.fence_tablet(T, Epoch(3)).unwrap();
    assert!(!replay(&mut donor, NEW));
}

#[test]
fn snapshot_over_one_rpc_chunk_restores_every_sample_across_bounded_parts() {
    const FRAMES: u64 = 8;
    const ROWS_PER_FRAME: u32 = 8192;
    let clock = Arc::new(SimClock::new(0));
    let disk = || {
        CrashFs::with_limits(hourwing_faultfs::CrashLimits {
            max_file_bytes: 4 << 20,
            max_total_bytes: 16 << 20,
            ..Default::default()
        })
    };
    let mut donor = open(disk(), &clock);
    register(&mut donor, TabletRole::Secondary);
    let series = def(SCOPE, 1, "counter", 1);
    for seq in 1..=FRAMES {
        let mut batch = frame(seq, OLD, &series, seq == 1, false);
        batch.samples = (0..ROWS_PER_FRAME)
            .map(|ord| {
                let timestamp_ms = ((seq - 1) * u64::from(ROWS_PER_FRAME) + u64::from(ord)) as i64;
                TimedSample {
                    series_id: series.series_id,
                    timestamp_ms,
                    start_timestamp_ms: 0,
                    value: SampleValue::Float(timestamp_ms as f64),
                    origin: OriginSeq::new(OLD, TabletSeq(seq), ord),
                }
            })
            .collect();
        apply(&mut donor, batch);
        if seq == FRAMES / 2 || seq == FRAMES {
            let parts = donor.sim_step_checkpoint_l0().unwrap();
            if seq == FRAMES / 2 {
                donor.sim_step_compact_l0_to_l1(parts[0].part_id).unwrap();
            }
        }
    }
    donor.promote_rebuild_primary(T, NEW).unwrap();
    let image = donor.export_rebuild_snapshot(T, NEW).unwrap();
    assert!(image.len() > 1 << 20);
    let mut target = open(disk(), &clock);
    target.install_rebuild_snapshot(T, NEW, &image).unwrap();
    let parts = target.l0_parts(T).unwrap();
    assert!(parts.len() > 1);
    assert!(parts
        .iter()
        .all(|part| part.sections.iter().map(|s| s.sample_count).sum::<u64>() <= 16_384));
    let samples = rows(&target, &series, FRAMES);
    assert_eq!(samples.len() as u64, FRAMES * u64::from(ROWS_PER_FRAME));
    for (i, row) in samples.iter().enumerate() {
        assert_eq!(
            (row.timestamp_ms, &row.value),
            (i as i64, &SampleValue::Float(i as f64))
        );
    }
    eprintln!(
        "{} rows, {} snapshot bytes (Vec capacity {}), {} output parts",
        samples.len(),
        image.len(),
        image.capacity(),
        parts.len()
    );
}
