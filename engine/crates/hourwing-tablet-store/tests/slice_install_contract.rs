// SPDX-License-Identifier: Apache-2.0
//! Storage-level slice identity, coverage and crash recovery.
use hourwing_faultfs::{CrashFs, File, Fs, Open};
use hourwing_tablet_contract::{
    CanonicalLabel, CommittedReadView, ContractError, CoverageManifest, Epoch, LogicalSliceChunk,
    LogicalSliceHeader, LogicalSliceSelector, NodeId, NodeReplicateBatch, NodeWriteBatch,
    OriginSeq, ReadWatermark, SampleValue, ScopeGroupId, ScopeId, SeqRange, SimClock, SlotId,
    SlotRange, SubBatchId, TabletId, TabletRegistration, TabletRole, TabletSeq,
    TabletStorageEngine, TabletWriteSubBatch, TimeRange,
};
use hourwing_tablet_store::{
    compute_logical_slice_digest, l1_part_filename, PersistentTabletPool, TabletPoolConfig,
};
use std::sync::Arc;

type Pool = PersistentTabletPool<CrashFs, SimClock>;
const T: TabletId = TabletId(1);
const G: ScopeGroupId = ScopeGroupId::SHARED;
const E: Epoch = Epoch(1);
const A: ScopeId = ScopeId(2);
const B: ScopeId = ScopeId(3);
const ALL: TimeRange = CoverageManifest::ALL_TIME;

fn slots() -> SlotRange {
    SlotRange::new(0, 127).unwrap()
}

fn open(fs: &CrashFs, root: &str) -> Pool {
    Pool::open(
        fs.clone(),
        root,
        Arc::new(SimClock::new(5000)),
        TabletPoolConfig::default(),
    )
    .unwrap()
}

fn register(pool: &mut Pool, role: TabletRole) {
    let coverage = if role == TabletRole::Learner {
        CoverageManifest::new_enrolling_with_backfill(
            G,
            T,
            slots(),
            E,
            TabletSeq(2),
            Some(ALL),
            NodeId(1),
        )
        .unwrap()
    } else {
        CoverageManifest::new_full(G, T, slots(), E)
    };
    pool.register_tablet(TabletRegistration::standard(
        G,
        T,
        slots(),
        E,
        role,
        coverage,
    ))
    .unwrap();
}

fn write(pool: &mut Pool, scope: ScopeId, n: u64) {
    let labels = vec![CanonicalLabel::new("__name__", "slice_test").unwrap()];
    let (def, fresh) = pool
        .allocate_series(T, scope, SlotId(1), labels, OriginSeq::ZERO)
        .unwrap();
    let id = def.series_id;
    let out = pool.submit_node_write_batch(NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: T,
            epoch: E,
            scope_id: scope,
            sub_batch_id: SubBatchId(n.into()),
            payload_sha256: [n as u8; 32],
            series_defs: if fresh { vec![def] } else { Vec::new() },
            samples: vec![(id, 100 * n as i64, SampleValue::Float(n as f64))],
            exemplars: Vec::new(),
        }],
    });
    assert!(matches!(out.results.as_slice(), [Ok(_)]), "{out:?}");
}

fn source(second: ScopeId) -> Pool {
    let mut src = open(&CrashFs::new(), "/source");
    register(&mut src, TabletRole::Primary);
    write(&mut src, A, 1);
    write(&mut src, second, 2);
    src.advance_committed_seq(T, E, TabletSeq(2)).unwrap();
    src
}

fn export(
    src: &Pool,
    start: u64,
    end: u64,
    window: TimeRange,
    scope: Option<ScopeId>,
) -> (LogicalSliceHeader, Vec<LogicalSliceChunk>) {
    src.export_logical_slice(&LogicalSliceSelector {
        scope_group: G,
        tablet_id: T,
        slot_range: slots(),
        scope_filter: scope,
        seq_range: SeqRange::new(TabletSeq(start), TabletSeq(end)).unwrap(),
        time_range: window,
    })
    .unwrap()
}

fn times(pool: &Pool, scope: ScopeId) -> Vec<i64> {
    let fence = pool.tablet_fence_state(T).unwrap();
    let wm = ReadWatermark::new(fence.installed_epoch, fence.committed_seq);
    let view = pool.open_read_view(T, scope, wm).unwrap();
    let mut times = Vec::new();
    for def in view.visible_series() {
        for row in view.query_series_samples(def.series_id, ALL).unwrap() {
            times.push(row.timestamp_ms);
        }
    }
    times.sort_unstable();
    times
}

#[test]
fn staged_files_cannot_be_relabelled_as_another_window_or_payload() {
    let src = source(A);
    let (a, ca) = export(
        &src,
        1,
        2,
        TimeRange::inclusive(i64::MIN, 150).unwrap(),
        None,
    );
    let (b, cb) = export(
        &src,
        1,
        2,
        TimeRange::inclusive(151, i64::MAX).unwrap(),
        None,
    );
    assert_eq!(ca[0].samples[0].series_id, cb[0].samples[0].series_id);
    let fs = CrashFs::new();
    let mut target = open(&fs, "/target");
    target.enable_catalog_v2();
    register(&mut target, TabletRole::Learner);
    let before = target.tablet_coverage(T).unwrap().clone();
    let seq = target.manifest_seq();
    let mut altered = a.clone();
    altered.max_local_by_slot.insert(SlotId(7), 17);
    assert_ne!(altered, a);
    let mut tampered = ca.clone();
    tampered[0].samples[0].value = SampleValue::Float(999.0);
    let staged = target
        .slice_part_writer(T, E, &ca)
        .unwrap()
        .write(&a, &ca)
        .unwrap();
    assert!(matches!(
        target.install_staged_slice(&a, &tampered, staged),
        Err(ContractError::SliceIntegrityMismatch(_))
    ));
    for (header, chunks) in [(&b, &cb), (&a, &cb), (&altered, &ca)] {
        let staged = target
            .slice_part_writer(T, E, &ca)
            .unwrap()
            .write(&a, &ca)
            .unwrap();
        assert!(target.install_staged_slice(header, chunks, staged).is_err());
        assert_eq!(target.manifest_seq(), seq);
        assert_eq!(target.tablet_coverage(T).unwrap(), &before);
        assert!(target.l1_parts(T).unwrap().is_empty());
    }
    drop(target);
    let recovered = fs.crash_image().recover();
    let mut target = open(&recovered, "/target");
    assert_eq!(target.tablet_coverage(T).unwrap(), &before);
    assert!(target.l1_parts(T).unwrap().is_empty());
    for (header, chunks) in [(&a, &ca), (&b, &cb)] {
        let staged = target
            .slice_part_writer(T, E, chunks)
            .unwrap()
            .write(header, chunks)
            .unwrap();
        let copied = chunks.to_vec();
        target
            .install_staged_slice(header, &copied, staged)
            .unwrap();
    }
    target.promote_learner_to_secondary(T, Epoch(2)).unwrap();
    drop(target);
    assert_eq!(
        times(&open(&recovered.crash_image().recover(), "/target"), A),
        [100, 200]
    );
}

#[test]
fn an_empty_commit_prefix_cannot_become_history_on_automatic_handoff() {
    use hourwing_tablet_store::RoleChange;
    let fs = CrashFs::new();
    let mut pool = open(&fs, "/source");
    register(&mut pool, TabletRole::Primary);
    write(&mut pool, A, 1);
    let (header, _) = export(&source(A), 1, 1, ALL, None);
    let verify = |pool: &Pool| {
        let fence = pool.tablet_fence_state(T).unwrap();
        assert_eq!(fence.role, TabletRole::FencedIsolate);
        assert_eq!(fence.durable_seq, TabletSeq(1));
        assert_eq!(fence.committed_seq, TabletSeq::ZERO);
        assert_eq!(
            pool.tablet_coverage(T).unwrap().committed_seq,
            TabletSeq::ZERO
        );
        assert!(pool.export_logical_slice(&header.selector).is_err());
    };
    for _ in 0..2 {
        pool.apply_role_changes(&[RoleChange::Retain(T, Epoch(2))])
            .unwrap()
            .pop()
            .unwrap()
            .unwrap();
        verify(&pool);
    }
    verify(&open(&fs.crash_image().recover(), "/source"));
}

#[test]
fn explicit_clean_donor_keeps_its_authorized_cut_on_replay() {
    let fs = CrashFs::new();
    let mut pool = open(&fs, "/source");
    register(&mut pool, TabletRole::Primary);
    write(&mut pool, A, 1);
    pool.fence_tablet(T, Epoch(2)).unwrap();
    pool.mark_retained_source(T, None).unwrap();
    let verify = |pool: &Pool| {
        let fence = pool.tablet_fence_state(T).unwrap();
        assert_eq!(fence.role, TabletRole::RetainedSource);
        assert_eq!(fence.committed_seq, TabletSeq(1));
        assert_eq!(export(pool, 1, 1, ALL, None).1[0].samples.len(), 1);
    };
    verify(&pool);
    verify(&open(&fs.crash_image().recover(), "/source"));
}

#[test]
fn a_finite_initial_window_cannot_advance_an_unenrolled_learner() {
    let src = source(A);
    let (header, chunks) = export(&src, 1, 2, TimeRange::inclusive(0, 150).unwrap(), None);
    let fs = CrashFs::new();
    let mut pool = open(&fs, "/learner");
    pool.register_tablet(TabletRegistration::standard(
        G,
        T,
        slots(),
        E,
        TabletRole::Learner,
        CoverageManifest::new_full(G, T, slots(), E),
    ))
    .unwrap();
    let before = pool.manifest_seq();
    assert!(pool.install_logical_slice(&header, &chunks).is_err());
    let staged = pool
        .slice_part_writer(T, E, &chunks)
        .unwrap()
        .write(&header, &chunks)
        .unwrap();
    assert!(pool.install_staged_slice(&header, &chunks, staged).is_err());
    assert_eq!(pool.manifest_seq(), before);
    assert_eq!(
        pool.tablet_fence_state(T).unwrap().committed_seq,
        TabletSeq::ZERO
    );
    let mut recovered = open(&fs.crash_image().recover(), "/learner");
    assert_eq!(
        recovered.tablet_fence_state(T).unwrap().durable_seq,
        TabletSeq::ZERO
    );
    let (header, chunks) = export(&src, 1, 2, ALL, None);
    recovered.install_logical_slice(&header, &chunks).unwrap();
    recovered.promote_learner_to_secondary(T, E).unwrap();
    assert_eq!(times(&recovered, A), vec![100, 200]);
}

#[test]
fn a_definition_must_be_visible_at_every_sample_cut() {
    let (mut header, mut chunks) = export(&source(A), 1, 2, ALL, None);
    chunks[0].series_defs[0].first_origin = OriginSeq::new(E, TabletSeq(2), 0);
    header.content_sha256 = compute_logical_slice_digest(&header.selector, &chunks);
    let mut target = open(&CrashFs::new(), "/dest");
    register(&mut target, TabletRole::Learner);
    let before = target.manifest_seq();
    assert!(target.install_logical_slice(&header, &chunks).is_err());
    assert!(target
        .slice_part_writer(T, E, &chunks)
        .unwrap()
        .write(&header, &chunks)
        .is_err());
    assert_eq!(target.manifest_seq(), before);
}

#[test]
fn a_valid_digest_does_not_make_an_out_of_bounds_sample_installable() {
    let src = source(A);
    let (header, chunks) = export(&src, 1, 2, TimeRange::inclusive(0, 150).unwrap(), None);
    let mut target = open(&CrashFs::new(), "/target");
    register(&mut target, TabletRole::Learner);
    let before = target.manifest_seq();
    for case in 0..4 {
        let mut bad = chunks.clone();
        let row = &mut bad[0].samples[0];
        match case {
            0 => row.timestamp_ms = 151,
            1 => row.origin.tablet_seq = 3,
            2 => row.origin.epoch = 2,
            _ => row.origin.epoch = 0,
        }
        let mut signed = header.clone();
        signed.content_sha256 = compute_logical_slice_digest(&signed.selector, &bad);
        assert!(target.install_logical_slice(&signed, &bad).is_err());
        assert!(target
            .slice_part_writer(T, E, &bad)
            .unwrap()
            .write(&signed, &bad)
            .is_err());
    }
    assert_eq!(target.manifest_seq(), before);
    assert!(!target.tablet_coverage(T).unwrap().is_fully_caught_up());
}

#[test]
fn reservation_count_and_failed_create_never_remove_another_writers_file() {
    let src = source(B);
    let (both, chunks) = export(&src, 1, 2, ALL, None);
    let (one, single) = export(&src, 1, 1, ALL, None);
    assert_eq!(chunks.len(), 2);
    let fs = CrashFs::new();
    let mut target = open(&fs, "/target");
    register(&mut target, TabletRole::Learner);
    let short = target.slice_part_writer(T, E, &single).unwrap();
    let other = target
        .slice_part_writer(T, E, &single)
        .unwrap()
        .write(&one, &single)
        .unwrap();
    let second = target.root().join(l1_part_filename(2));
    let original = fs.metadata(&second).unwrap().len;
    assert!(short.write(&both, &chunks).is_err());
    assert_eq!(fs.metadata(&second).unwrap().len, original);
    assert!(fs
        .metadata(&target.root().join(l1_part_filename(1)))
        .is_err());
    target.install_staged_slice(&one, &single, other).unwrap();
    assert!(!target.tablet_coverage(T).unwrap().is_fully_caught_up());
    assert_eq!(
        target.tablet_coverage(T).unwrap().pending_time_ranges(),
        &[ALL]
    );
    let long = target.slice_part_writer(T, E, &chunks).unwrap();
    assert!(long.write(&one, &single).is_err());

    // Even an exact reservation can encounter an existing path. Only the
    // successful first create is ours to roll back.
    let writer = target.slice_part_writer(T, E, &chunks).unwrap();
    let existing = target.root().join(l1_part_filename(6));
    drop(fs.open(&existing, Open::NEW).unwrap());
    assert!(writer.write(&both, &chunks).is_err());
    assert!(fs
        .metadata(&target.root().join(l1_part_filename(5)))
        .is_err());
    assert!(fs.metadata(&existing).is_ok());
    assert_eq!(fs.metadata(&second).unwrap().len, original);
    let (two, remaining) = export(&src, 2, 2, ALL, None);
    let done = target.install_logical_slice(&two, &remaining).unwrap();
    assert!(done.fully_caught_up);
    target.promote_learner_to_secondary(T, Epoch(2)).unwrap();
    assert_eq!(times(&target, A), [100]);
    assert_eq!(times(&target, B), [200]);
}

#[test]
fn replaced_part_is_neither_published_nor_unlinked_even_at_the_same_length() {
    let src = source(A);
    let (header, chunks) = export(&src, 1, 2, ALL, None);
    let fs = CrashFs::new();
    let mut target = open(&fs, "/target");
    register(&mut target, TabletRole::Learner);
    let first = target
        .slice_part_writer(T, E, &chunks)
        .unwrap()
        .write(&header, &chunks)
        .unwrap();
    let path = target.root().join(l1_part_filename(1));
    let other = target.root().join(l1_part_filename(2));
    let old = fs.metadata(&path).unwrap();
    fs.open(&other, Open::NEW)
        .unwrap()
        .set_len(old.len)
        .unwrap();
    let replacement = fs.metadata(&other).unwrap();
    assert_eq!(old.len, replacement.len);
    assert_ne!(old.inode, replacement.inode);
    fs.rename(&other, &path).unwrap();
    assert!(target
        .install_staged_slice(&header, &chunks, first)
        .is_err());
    assert_eq!(fs.metadata(&path).unwrap(), replacement);
    assert!(target.l1_parts(T).unwrap().is_empty());
    assert!(!target.tablet_coverage(T).unwrap().is_fully_caught_up());
}

#[test]
fn staged_files_belong_to_one_open_pool_and_epoch() {
    let src = source(A);
    let (header, chunks) = export(&src, 1, 2, ALL, None);
    let fs = CrashFs::new();
    let mut target = open(&fs, "/target");
    let mut other = open(&fs, "/other");
    for pool in [&mut target, &mut other] {
        register(pool, TabletRole::Secondary);
    }
    let stage = |pool: &mut Pool| {
        pool.slice_part_writer(T, E, &chunks)
            .unwrap()
            .write(&header, &chunks)
            .unwrap()
    };
    let foreign = stage(&mut target);
    let own = stage(&mut other);
    assert!(other
        .install_backfill_page(&header, &chunks, foreign, None, false)
        .is_err());
    other.install_staged_slice(&header, &chunks, own).unwrap();
    let stale = stage(&mut target);
    target.advance_incumbent_epoch(T, Epoch(2)).unwrap();
    assert!(matches!(
        target.install_staged_slice(&header, &chunks, stale),
        Err(ContractError::StaleEpoch { .. })
    ));
    assert!(target.l1_parts(T).unwrap().is_empty());
    let fenced = target
        .slice_part_writer(T, Epoch(2), &chunks)
        .unwrap()
        .write(&header, &chunks)
        .unwrap();
    target.fence_tablet(T, Epoch(3)).unwrap();
    assert!(matches!(
        target.install_staged_slice(&header, &chunks, fenced),
        Err(ContractError::StaleEpoch { .. })
    ));
    assert!(target.slice_part_writer(T, Epoch(2), &chunks).is_err());
}

#[test]
fn stale_stage_cannot_unlink_reused_ids_after_reopen() {
    let src = source(A);
    let (header, chunks) = export(&src, 1, 2, ALL, None);
    let fs = CrashFs::new();
    let mut target = open(&fs, "/target");
    register(&mut target, TabletRole::Learner);
    let stale = target
        .slice_part_writer(T, E, &chunks)
        .unwrap()
        .write(&header, &chunks)
        .unwrap();
    drop(target);
    let mut target = open(&fs, "/target");
    let live = target
        .slice_part_writer(T, E, &chunks)
        .unwrap()
        .write(&header, &chunks)
        .unwrap();
    assert!(target
        .install_staged_slice(&header, &chunks, stale)
        .is_err());
    target.install_staged_slice(&header, &chunks, live).unwrap();
    target.promote_learner_to_secondary(T, Epoch(2)).unwrap();
    assert_eq!(times(&target, A), [100, 200]);
}

#[test]
fn one_scope_never_completes_tablet_coverage_or_allows_promotion() {
    let src = source(B);
    let (filtered, chunks) = export(&src, 1, 2, ALL, Some(A));
    let fs = CrashFs::new();
    let mut target = open(&fs, "/target");
    register(&mut target, TabletRole::Learner);
    let before = target.tablet_coverage(T).unwrap().clone();
    assert!(target.install_logical_slice(&filtered, &chunks).is_err());
    let staged = target
        .slice_part_writer(T, E, &chunks)
        .unwrap()
        .write(&filtered, &chunks)
        .unwrap();
    assert!(target
        .install_backfill_page(&filtered, &chunks, staged, None, false)
        .is_err());
    let (partial, chunks) = export(&src, 1, 1, TimeRange::inclusive(0, 150).unwrap(), None);
    assert!(target.install_logical_slice(&partial, &chunks).is_err());
    assert_eq!(target.tablet_coverage(T).unwrap(), &before);
    assert!(target.promote_learner_to_secondary(T, Epoch(2)).is_err());
    drop(target);
    let recovered = fs.crash_image().recover();
    let mut target = open(&recovered, "/target");
    assert!(!target.tablet_coverage(T).unwrap().is_fully_caught_up());
    let (full, chunks) = export(&src, 1, 2, ALL, None);
    target.install_logical_slice(&full, &chunks).unwrap();
    target.promote_learner_to_secondary(T, Epoch(2)).unwrap();
    drop(target);
    let target = open(&recovered.crash_image().recover(), "/target");
    assert_eq!(times(&target, A), [100]);
    assert_eq!(times(&target, B), [200]);
}

#[test]
fn advancing_slice_checkpoints_the_previous_wal_only_prefix_in_the_same_manifest() {
    for staged in [false, true] {
        let mut src = open(&CrashFs::new(), "/source");
        register(&mut src, TabletRole::Primary);
        let fs = CrashFs::new();
        let mut target = open(&fs, "/target");
        if staged {
            target.enable_catalog_v2();
        }
        register(&mut target, TabletRole::Secondary);
        write(&mut src, A, 1);
        let mut frames = src.pending_primary_replication(T, E).unwrap();
        assert_eq!(frames.len(), 1);
        frames[0].piggybacked_committed_seq = TabletSeq::ZERO;
        let ack = target.apply_node_replicate_batch(NodeReplicateBatch { frames });
        assert!(matches!(ack.results.as_slice(), [Ok(_)]), "{ack:?}");
        assert_eq!(target.replica_replay_count(), 1);
        assert_eq!(
            target.tablet_fence_state(T).unwrap().committed_seq,
            TabletSeq::ZERO
        );
        write(&mut src, B, 2);
        src.advance_committed_seq(T, E, TabletSeq(2)).unwrap();
        let (header, chunks) = export(&src, 2, 2, ALL, None);
        assert!(target.install_logical_slice(&header, &chunks).is_err());
        assert_eq!(target.replica_replay_count(), 1);
        target.advance_committed_seq(T, E, TabletSeq(1)).unwrap();
        assert_eq!(
            target.tablet_fence_state(T).unwrap().checkpoint_cut_seq,
            TabletSeq::ZERO
        );
        assert!(target.l0_parts(T).unwrap().is_empty());
        let before = target.manifest_seq();
        if staged {
            let parts = target
                .slice_part_writer(T, E, &chunks)
                .unwrap()
                .write(&header, &chunks)
                .unwrap();
            target
                .install_staged_slice(&header, &chunks, parts)
                .unwrap();
        } else {
            target.install_logical_slice(&header, &chunks).unwrap();
        }
        assert_eq!(target.manifest_seq(), before + 1);
        assert_eq!(
            target.tablet_fence_state(T).unwrap().checkpoint_cut_seq,
            TabletSeq(2)
        );
        drop(target);
        let target = open(&fs.crash_image().recover(), "/target");
        assert_eq!(target.replica_replay_count(), 0);
        assert_eq!(times(&target, A), [100]);
        assert_eq!(times(&target, B), [200]);
        assert!(target.tablet_coverage(T).unwrap().is_fully_caught_up());
    }
}
