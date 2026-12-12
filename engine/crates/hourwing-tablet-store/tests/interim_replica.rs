// SPDX-License-Identifier: Apache-2.0
//! Storage operations behind interim WAL replicas: an interim secondary copies history in
//! bounded slices whose part files are written outside the pool, a returning replica keeps
//! the prefix it shares with the primary, and a primary replicates its uncommitted tail to the
//! secondary of a newer epoch.

use hourwing_faultfs::{CrashFs, Fs};
use hourwing_tablet_contract::{
    CanonicalLabel, CommittedReadView, CoverageManifest, Epoch, EpochSeqSpan, LineageHistory,
    LogicalSliceSelector, NodeId, NodeWriteBatch, OriginSeq, ReadWatermark, SampleValue,
    ScopeGroupId, ScopeId, SeqRange, SimClock, SlotId, SlotRange, SubBatchId, TabletId,
    TabletRegistration, TabletRole, TabletSeq, TabletStorageEngine, TabletWriteSubBatch, TimeRange,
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
    let target = open(&fs, "/interim", &clock);
    assert_eq!(part_files(&fs, "/interim"), parts_before);
    assert_eq!(rows(&target, ReadWatermark::new(epoch, cut)).len(), 48);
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
fn rejoin_keeps_the_shared_prefix_and_drops_an_unacknowledged_tail() {
    let clock = Arc::new(SimClock::new(5_000_000));
    for tail_shared in [false, true] {
        let fs = CrashFs::new();
        let mut old = primary(&fs, "/old", &clock);
        for round in 1..=3u64 {
            write(&mut old, Epoch(1), round, 2, round as i64 * 1000, true);
        }
        // Durable on this replica only: never acknowledged.
        write(&mut old, Epoch(1), 4, 2, 4000, false);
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
                    authoritative,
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
        // Rows above the kept prefix are gone, before and after a restart.
        let expected = keep as usize * 2;
        let wm = ReadWatermark::new(Epoch(3), TabletSeq(6));
        assert_eq!(rows(&old, wm).len(), expected);
        drop(old);
        let reopened = open(&fs.crash_image().recover(), "/old", &clock);
        assert_eq!(rows(&reopened, wm).len(), expected);
        assert_eq!(
            reopened.tablet_fence_state(TID).unwrap().installed_epoch,
            Epoch(3)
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
