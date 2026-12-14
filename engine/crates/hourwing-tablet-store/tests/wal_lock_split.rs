// SPDX-License-Identifier: Apache-2.0
//! Verification suite for unlocked contiguous-LSN WAL fsync (`WalIo` + 3-phase prepare/flush/publish,
//! R-03 Step 1 in `docs/design-proposals/write-path-lock-split.md` §3.1).

use hourwing_faultfs::{Action, CrashFs, FaultFs, Fs, Op, PathMatch, Rule};
use hourwing_tablet_contract::coverage::{CoverageManifest, TimeRange};
use hourwing_tablet_contract::engine::{
    CommittedReadView, NodeWriteBatch, TabletRegistration, TabletStorageEngine, TabletWriteSubBatch,
};
use hourwing_tablet_contract::fence::TabletRole;
use hourwing_tablet_contract::ids::{
    Epoch, OriginSeq, ReadWatermark, ScopeGroupId, ScopeId, SeriesId, SlotId, SlotRange,
    SubBatchId, TabletId, TabletSeq,
};
use hourwing_tablet_contract::lease::SimClock;
use hourwing_tablet_contract::series::{CanonicalLabel, SeriesDef};
use hourwing_tablet_contract::SampleValue;
use hourwing_tablet_store::{
    OnlineMaintenance, PersistentTabletPool, PreparedCommitAdvance, PreparedWriteBatch,
    TabletPoolConfig,
};
use parking_lot::Mutex;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

fn register_primary<F: Fs>(
    pool: &mut PersistentTabletPool<F, SimClock>,
    tablet_id: TabletId,
    slot_range: SlotRange,
) {
    let cov = CoverageManifest::new_full(ScopeGroupId(1), tablet_id, slot_range, Epoch(1));
    pool.register_tablet(TabletRegistration::standard(
        ScopeGroupId(1),
        tablet_id,
        slot_range,
        Epoch(1),
        TabletRole::Primary,
        cov,
    ))
    .expect("register primary");
}

fn series_def(slot: u16, local: u64, host: &str) -> SeriesDef {
    SeriesDef::new(
        ScopeId(2),
        SeriesId::encode(SlotId(slot), local).expect("series id"),
        vec![
            CanonicalLabel::new("__name__", "http_requests_total").expect("name"),
            CanonicalLabel::new("host", host).expect("host"),
        ],
        OriginSeq::ZERO,
    )
    .expect("series def")
}

fn make_sub_batch(
    tablet_id: TabletId,
    id: u128,
    def: Option<SeriesDef>,
    series_id: SeriesId,
    ts: i64,
    value: f64,
) -> NodeWriteBatch {
    NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id,
            epoch: Epoch(1),
            scope_id: ScopeId(2),
            sub_batch_id: SubBatchId(id),
            payload_sha256: [id as u8; 32],
            series_defs: def.into_iter().collect(),
            samples: vec![(series_id, ts, SampleValue::Float(value))],
            exemplars: Vec::new(),
        }],
    }
}

/// §3.1 Test 1: A 2-second WAL `sync_data` delay must NOT block concurrent reads or fence/lease checks.
#[test]
fn slow_wal_sync_does_not_block_reads_or_lease_check() {
    let root = Path::new("/slow-wal");
    let base_fs = CrashFs::new();
    base_fs.mkdir(root).expect("mkdir");
    let wal_path = root.join("wal-0000000000000001.log");
    // 1st SyncData = segment header, 2nd = seed write, 3rd = seed commit, 4th = delayed write!
    let fault_fs = FaultFs::new(
        base_fs,
        7,
        vec![Rule {
            op: Op::SyncData,
            path: PathMatch::Exact(wal_path),
            action: Action::Delay(Duration::from_secs(2)),
            nth: Some(4),
            one_in: 1,
        }],
    )
    .expect("faultfs");

    let clock = Arc::new(SimClock::new(1_000));
    let mut pool = PersistentTabletPool::open(fault_fs, root, clock, TabletPoolConfig::default())
        .expect("open");
    let tid = TabletId(1);
    register_primary(&mut pool, tid, SlotRange::new(0, 63).expect("range"));
    let def = series_def(0, 1, "h1");
    let sid = def.series_id;

    // Seed one committed row before the delayed write.
    let (seed_out, _) = pool.submit_node_write_batch_for_replicate(
        make_sub_batch(tid, 1, Some(def), sid, 1_000, 10.0),
        &[],
    );
    assert!(seed_out.results[0].is_ok());
    pool.advance_committed_batch(&[(tid, Epoch(1), TabletSeq(1))])
        .expect("commit seed");

    let shared = Arc::new(Mutex::new(pool));
    let flush_started = Arc::new(AtomicBool::new(false));

    let writer_pool = Arc::clone(&shared);
    let started_flag = Arc::clone(&flush_started);
    let writer = std::thread::spawn(move || {
        let prepared = writer_pool.lock().prepare_node_write_batch_for_replicate(
            make_sub_batch(tid, 2, None, sid, 2_000, 20.0),
            &[],
        );
        let PreparedWriteBatch::Pending {
            flush,
            tentative_results,
            wal_sync_ops,
        } = prepared
        else {
            panic!("expected pending write batch");
        };
        started_flag.store(true, Ordering::Release);
        let flush_res = flush.flush_durable_for_replicate();
        let (out, _) = writer_pool.lock().finish_prepared_write_batch(
            tentative_results,
            wal_sync_ops,
            flush_res,
        );
        assert!(out.results[0].is_ok());
    });

    while !flush_started.load(Ordering::Acquire) {
        std::thread::yield_now();
    }
    // Give the writer thread a moment to enter the 2-second WAL sync_data delay.
    std::thread::sleep(Duration::from_millis(80));

    // Perform concurrent fence check + committed read while WAL sync_data is stalled for 2s.
    let read_start = Instant::now();
    let (durable_before_publish, rows) = {
        let guard = shared.lock();
        let fence = guard.tablet_fence_state(tid).expect("fence");
        let durable = fence.durable_seq;
        let view = guard
            .open_read_view(
                tid,
                ScopeId(2),
                ReadWatermark::new(Epoch(1), fence.committed_seq),
            )
            .expect("read view");
        let rows = view
            .query_series_samples(sid, TimeRange::inclusive(0, 10_000).expect("range"))
            .expect("query");
        (durable, rows)
    };
    let read_elapsed = read_start.elapsed();
    assert!(
        read_elapsed < Duration::from_millis(50),
        "concurrent read + fence check blocked on slow WAL sync_data: took {read_elapsed:?}"
    );
    // Unpublished write must NOT be visible before flush + publish completes.
    assert_eq!(durable_before_publish, TabletSeq(1));
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].value, SampleValue::Float(10.0));

    writer.join().expect("writer finished");
    assert_eq!(
        shared
            .lock()
            .tablet_fence_state(tid)
            .expect("fence")
            .durable_seq,
        TabletSeq(2)
    );
}

/// §3.1 Test 2: When 2 pending batches are queued and the first `sync_data` fails, BOTH fail,
/// the pool is fail-stop poisoned, and zero receipts or durable_seq advances leak.
#[test]
fn failed_sync_with_two_pending_batches_fails_both_and_poisons_pool() {
    let root = Path::new("/fail-two");
    let base_fs = CrashFs::new();
    base_fs.mkdir(root).expect("mkdir");
    let wal_path = root.join("wal-0000000000000001.log");
    // 1st SyncData = segment header, 2nd = first write batch -> fail!
    let fault_fs = FaultFs::new(
        base_fs,
        11,
        vec![Rule {
            op: Op::SyncData,
            path: PathMatch::Exact(wal_path),
            action: Action::SyncFailure,
            nth: Some(2),
            one_in: 1,
        }],
    )
    .expect("faultfs");

    let clock = Arc::new(SimClock::new(1_000));
    let mut pool = PersistentTabletPool::open(fault_fs, root, clock, TabletPoolConfig::default())
        .expect("open");
    let t1 = TabletId(1);
    let t2 = TabletId(2);
    register_primary(&mut pool, t1, SlotRange::new(0, 31).expect("r1"));
    register_primary(&mut pool, t2, SlotRange::new(32, 63).expect("r2"));
    let d1 = series_def(0, 1, "h1");
    let d2 = series_def(32, 1, "h2");
    let s1 = d1.series_id;
    let s2 = d2.series_id;

    let shared = Arc::new(Mutex::new(pool));
    // Prepare BOTH batches under the lock before flushing either.
    let (p1, p2) = {
        let mut g = shared.lock();
        let p1 = g.prepare_node_write_batch_for_replicate(
            make_sub_batch(t1, 10, Some(d1), s1, 1_000, 1.0),
            &[],
        );
        let p2 = g.prepare_node_write_batch_for_replicate(
            make_sub_batch(t2, 20, Some(d2), s2, 2_000, 2.0),
            &[],
        );
        (p1, p2)
    };
    let (
        PreparedWriteBatch::Pending {
            flush: f1,
            tentative_results: r1,
            wal_sync_ops: o1,
        },
        PreparedWriteBatch::Pending {
            flush: f2,
            tentative_results: r2,
            wal_sync_ops: o2,
        },
    ) = (p1, p2)
    else {
        panic!("expected both batches pending");
    };

    let s_ref = Arc::clone(&shared);
    let h2 = std::thread::spawn(move || {
        let res = f2.flush_durable_for_replicate();
        s_ref.lock().finish_prepared_write_batch(r2, o2, res).0
    });
    let res1 = f1.flush_durable_for_replicate();
    let out1 = shared.lock().finish_prepared_write_batch(r1, o1, res1).0;
    let out2 = h2.join().expect("thread 2");

    assert!(out1.results[0].is_err(), "batch 1 must fail on sync error");
    assert!(out2.results[0].is_err(), "batch 2 must fail on sync error");
    let g = shared.lock();
    assert!(g.is_poisoned(), "pool must be fail-stop poisoned");
    assert_eq!(
        g.tablet_fence_state(t1).expect("f1").durable_seq,
        TabletSeq::ZERO
    );
    assert_eq!(
        g.tablet_fence_state(t2).expect("f2").durable_seq,
        TabletSeq::ZERO
    );
}

/// §3.1 Test 3: Crash after `sync_data` succeeds but BEFORE `publish_wal_up_to` runs recovers
/// cleanly from WAL on reopen with all prior committed data intact.
#[test]
fn crash_between_sync_data_and_publish_recovers_cleanly_from_wal() {
    let root = Path::new("/crash-before-publish");
    let fs = CrashFs::new();
    fs.mkdir(root).expect("mkdir");
    let clock = Arc::new(SimClock::new(1_000));
    let mut pool = PersistentTabletPool::open(
        fs.clone(),
        root,
        Arc::clone(&clock),
        TabletPoolConfig::default(),
    )
    .expect("open");
    let tid = TabletId(1);
    register_primary(&mut pool, tid, SlotRange::new(0, 63).expect("range"));
    let def = series_def(0, 1, "h1");
    let sid = def.series_id;

    // Confirmed batch 1 (synced + published + committed).
    let (out1, _) = pool.submit_node_write_batch_for_replicate(
        make_sub_batch(tid, 1, Some(def), sid, 1_000, 100.0),
        &[],
    );
    assert!(out1.results[0].is_ok());
    pool.advance_committed_batch(&[(tid, Epoch(1), TabletSeq(1))])
        .expect("commit 1");

    // Batch 2: prepare + flush_durable (sync_data completes), then simulate sudden crash BEFORE publish!
    let prepared = pool.prepare_node_write_batch_for_replicate(
        make_sub_batch(tid, 2, None, sid, 2_000, 200.0),
        &[],
    );
    let PreparedWriteBatch::Pending { flush, .. } = prepared else {
        panic!("expected pending batch");
    };
    let meta = flush
        .flush_durable_for_replicate()
        .expect("wal sync succeeded")
        .0;
    assert!(meta.flushed_lsn >= 3);
    // Do NOT call publish_wal_up_to — crash immediately!
    let crash_img = fs.crash_image().recover();
    drop(pool);

    let reopened = PersistentTabletPool::open(crash_img, root, clock, TabletPoolConfig::default())
        .expect("reopen after crash");
    let fence = reopened.tablet_fence_state(tid).expect("fence");
    // Confirmed commit seq 1 is intact, and synced-but-unpublished seq 2 recovered into durable tail.
    assert_eq!(fence.committed_seq, TabletSeq(1));
    assert_eq!(fence.durable_seq, TabletSeq(2));
    let view = reopened
        .open_read_view(tid, ScopeId(2), ReadWatermark::new(Epoch(1), TabletSeq(1)))
        .expect("read view");
    let rows = view
        .query_series_samples(sid, TimeRange::inclusive(0, 10_000).expect("range"))
        .expect("query");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].value, SampleValue::Float(100.0));
}

/// §3.1 Test 4: Concurrent reads interleaved with split writes & commit advances never observe
/// unpublished data or any row past `committed_seq`.
#[test]
fn concurrent_reads_never_observe_unpublished_or_uncommitted_data() {
    let root = Path::new("/concurrent-rw");
    let fs = CrashFs::new();
    fs.mkdir(root).expect("mkdir");
    let clock = Arc::new(SimClock::new(1_000));
    let mut pool =
        PersistentTabletPool::open(fs, root, clock, TabletPoolConfig::default()).expect("open");
    let tid = TabletId(1);
    register_primary(&mut pool, tid, SlotRange::new(0, 63).expect("range"));
    let def = series_def(0, 1, "h1");
    let sid = def.series_id;

    let shared = Arc::new(Mutex::new(pool));
    let started = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicBool::new(false));
    let reader_pool = Arc::clone(&shared);
    let reader_started = Arc::clone(&started);
    let reader_done = Arc::clone(&done);

    let reader = std::thread::spawn(move || {
        reader_started.store(true, Ordering::Release);
        let mut last_committed = TabletSeq::ZERO;
        let mut reads = 0usize;
        while !reader_done.load(Ordering::Acquire) || reads == 0 {
            let guard = reader_pool.lock();
            let fence = guard.tablet_fence_state(tid).expect("fence");
            assert!(fence.committed_seq <= fence.durable_seq);
            assert!(fence.committed_seq >= last_committed);
            let wm = ReadWatermark::new(Epoch(1), fence.committed_seq);
            let view = guard.open_read_view(tid, ScopeId(2), wm).expect("view");
            let committed_seq = fence.committed_seq;
            drop(guard);

            let rows = view
                .query_series_samples(sid, TimeRange::inclusive(0, 1_000_000).expect("range"))
                .expect("query");
            assert_eq!(rows.len() as u64, committed_seq.0);
            for row in &rows {
                assert!(
                    row.origin.tablet_seq <= committed_seq.0,
                    "observed uncommitted/unpublished row seq {} > committed {}",
                    row.origin.tablet_seq,
                    committed_seq.0
                );
            }
            last_committed = committed_seq;
            reads += 1;
        }
        reads
    });

    while !started.load(Ordering::Acquire) {
        std::thread::yield_now();
    }
    for seq in 1u64..=60 {
        let maybe_def = (seq == 1).then(|| def.clone());
        let prepared = shared.lock().prepare_node_write_batch_for_replicate(
            make_sub_batch(
                tid,
                seq as u128,
                maybe_def,
                sid,
                (seq * 1000) as i64,
                seq as f64,
            ),
            &[],
        );
        let PreparedWriteBatch::Pending {
            flush,
            tentative_results,
            wal_sync_ops,
        } = prepared
        else {
            panic!("expected pending write");
        };
        let flush_res = flush.flush_durable_for_replicate();
        let (out, _) =
            shared
                .lock()
                .finish_prepared_write_batch(tentative_results, wal_sync_ops, flush_res);
        assert!(out.results[0].is_ok());

        let commit = shared
            .lock()
            .prepare_advance_committed_batch(&[(tid, Epoch(1), TabletSeq(seq))])
            .expect("prepare commit");
        if let PreparedCommitAdvance::Pending(cflush) = commit {
            let meta = cflush.flush_durable().expect("commit flush");
            shared.lock().publish_wal_up_to(&meta);
        }
    }

    done.store(true, Ordering::Release);
    let reads = reader.join().expect("reader finished");
    assert!(reads > 0);
    assert_eq!(
        shared
            .lock()
            .tablet_fence_state(tid)
            .expect("fence")
            .committed_seq,
        TabletSeq(60)
    );
}

/// Extra safety test: `OnlineMaintenance` running between `prepare` and `publish_wal_up_to`
/// must NOT lose its checkpoint cut / L0 part OR lose/duplicate the concurrently published rows.
#[test]
fn online_maintenance_between_prepare_and_publish_preserves_checkpoint_and_new_rows() {
    let root = Path::new("/online-interleave");
    let fs = CrashFs::new();
    fs.mkdir(root).expect("mkdir");
    let clock = Arc::new(SimClock::new(1_000));
    let mut pool = PersistentTabletPool::open(
        fs.clone(),
        root,
        Arc::clone(&clock),
        TabletPoolConfig::default(),
    )
    .expect("open");
    pool.enable_catalog_v2();
    let tid = TabletId(1);
    register_primary(&mut pool, tid, SlotRange::new(0, 63).expect("range"));
    let d1 = series_def(0, 1, "h1");
    let s1 = d1.series_id;

    // Write and commit 5 sequences so OnlineMaintenance has committed staging rows to checkpoint.
    for seq in 1u64..=5 {
        let (out, _) = pool.submit_node_write_batch_for_replicate(
            make_sub_batch(
                tid,
                seq as u128,
                (seq == 1).then(|| d1.clone()),
                s1,
                (seq * 1000) as i64,
                seq as f64,
            ),
            &[],
        );
        assert!(out.results[0].is_ok());
        pool.advance_committed_batch(&[(tid, Epoch(1), TabletSeq(seq))])
            .expect("commit");
    }

    let shared = Arc::new(Mutex::new(pool));

    // Step 1: Prepare seq 6 (with a brand-new SeriesDef d2!) while pool has seq 1..=5 uncheckpointed.
    let d2 = series_def(1, 1, "h2");
    let s2 = d2.series_id;
    let prepared = shared.lock().prepare_node_write_batch_for_replicate(
        make_sub_batch(tid, 6, Some(d2), s2, 6_000, 60.0),
        &[],
    );
    let PreparedWriteBatch::Pending {
        flush,
        tentative_results,
        wal_sync_ops,
    } = prepared
    else {
        panic!("expected pending write 6");
    };

    // Step 2: BEFORE seq 6 flushes or publishes, run OnlineMaintenance::step() to checkpoint seq 1..=5!
    let mut maint = OnlineMaintenance::default();
    let step = maint.step(&shared).expect("online maintenance step");
    assert_eq!(step.checkpoint_parts, 1);
    assert_eq!(step.checkpoint_rows, 5);
    assert!(step.manifest_published);

    // Step 3: Now flush & publish seq 6, then commit seq 6.
    let flush_res = flush.flush_durable_for_replicate();
    let (out6, _) =
        shared
            .lock()
            .finish_prepared_write_batch(tentative_results, wal_sync_ops, flush_res);
    assert!(out6.results[0].is_ok());
    shared
        .lock()
        .advance_committed_batch(&[(tid, Epoch(1), TabletSeq(6))])
        .expect("commit 6");

    // Verify checkpoint cut, L0 part, and ALL 6 rows (across s1 + s2) are intact!
    {
        let g = shared.lock();
        let fence = g.tablet_fence_state(tid).expect("fence");
        assert_eq!(fence.checkpoint_cut_seq, TabletSeq(5));
        assert_eq!(fence.committed_seq, TabletSeq(6));
        assert_eq!(g.l0_parts(tid).expect("l0").len(), 1);
        assert_eq!(
            g.maintenance_backlog().0,
            1,
            "only seq 6 should remain in staging"
        );
        let view = g
            .open_read_view(tid, ScopeId(2), ReadWatermark::new(Epoch(1), TabletSeq(6)))
            .expect("read view");
        assert_eq!(
            view.query_series_samples(s1, TimeRange::inclusive(0, 10_000).expect("r"))
                .expect("q1")
                .len(),
            5
        );
        let r2 = view
            .query_series_samples(s2, TimeRange::inclusive(0, 10_000).expect("r"))
            .expect("q2");
        assert_eq!(r2.len(), 1);
        assert_eq!(r2[0].value, SampleValue::Float(60.0));
    }

    // Reopen from CrashFs and verify everything survives crash recovery cleanly!
    let recovered_fs = fs.crash_image().recover();
    drop(shared);
    let reopened =
        PersistentTabletPool::open(recovered_fs, root, clock, TabletPoolConfig::default())
            .expect("reopen");
    let view = reopened
        .open_read_view(tid, ScopeId(2), ReadWatermark::new(Epoch(1), TabletSeq(6)))
        .expect("reopen view");
    assert_eq!(
        view.query_series_samples(s1, TimeRange::inclusive(0, 10_000).expect("r"))
            .expect("q1")
            .len(),
        5
    );
    let r2 = view
        .query_series_samples(s2, TimeRange::inclusive(0, 10_000).expect("r"))
        .expect("q2");
    assert_eq!(r2.len(), 1);
    assert_eq!(r2[0].value, SampleValue::Float(60.0));
}

#[test]
fn fence_snapshot_tracks_transitions_and_rwlock_supports_concurrent_reads_and_maintenance() {
    let fs = Arc::new(CrashFs::new());
    let root = Path::new("/wal_split_rwlock_snapshot");
    let clock = Arc::new(SimClock::new(10_000_000_000));
    let mut pool = PersistentTabletPool::open_shared(
        fs.clone(),
        root,
        Arc::clone(&clock),
        TabletPoolConfig::default(),
    )
    .expect("open");
    pool.enable_catalog_v2();
    let fences = pool.fence_snapshot();
    assert!(fences.watermarks().is_empty());

    let tid = TabletId(1);
    register_primary(&mut pool, tid, SlotRange::new(0, 63).expect("range"));
    assert_eq!(fences.watermarks(), vec![(ScopeGroupId(1), tid, 0)]);
    let snap = fences.get(tid).expect("registered tablet in snapshot");
    assert_eq!(snap.role, TabletRole::Primary);
    assert_eq!(snap.installed_epoch, Epoch(1));
    assert_eq!(snap.fenced_epoch, Epoch(1));
    assert_eq!(snap.committed_seq, TabletSeq::ZERO);

    let shared = Arc::new(parking_lot::RwLock::new(pool));
    let d1 = series_def(0, 1, "h1");
    let s1 = d1.series_id;

    // Split WAL write + commit advance must publish updated committed_seq into fence_snapshot.
    let prepared = shared.write().prepare_node_write_batch_for_replicate(
        make_sub_batch(tid, 1, Some(d1), s1, 1_000, 10.0),
        &[],
    );
    let PreparedWriteBatch::Pending {
        flush,
        tentative_results,
        wal_sync_ops,
    } = prepared
    else {
        panic!("expected pending write");
    };
    let flush_res = flush.flush_durable_for_replicate();
    let (out, _) =
        shared
            .write()
            .finish_prepared_write_batch(tentative_results, wal_sync_ops, flush_res);
    assert!(out.results[0].is_ok());
    // Durable but not yet committed: snapshot must still report committed_seq == 0.
    assert_eq!(fences.watermarks(), vec![(ScopeGroupId(1), tid, 0)]);

    shared
        .write()
        .advance_committed_batch(&[(tid, Epoch(1), TabletSeq(1))])
        .expect("commit");
    assert_eq!(fences.watermarks(), vec![(ScopeGroupId(1), tid, 1)]);

    // Hold exclusive RwLock write guard while another thread reads fence_snapshot lock-free.
    {
        let _exclusive = shared.write();
        let fences_bg = Arc::clone(&fences);
        let (tx, rx) = std::sync::mpsc::channel();
        let handle = std::thread::spawn(move || {
            let wm = fences_bg.watermarks();
            let entry = fences_bg.get(tid);
            let _ = tx.send((wm, entry));
        });
        let (wm, entry) = rx
            .recv_timeout(Duration::from_millis(200))
            .expect("fence_snapshot must not block on held pool write lock");
        assert_eq!(wm, vec![(ScopeGroupId(1), tid, 1)]);
        assert_eq!(entry.expect("entry").committed_seq, TabletSeq(1));
        handle.join().expect("join");
    }

    // Two concurrent RwLock readers enter simultaneously without serializing.
    let barrier = Arc::new(std::sync::Barrier::new(2));
    std::thread::scope(|scope| {
        for _ in 0..2 {
            let shared = Arc::clone(&shared);
            let barrier = Arc::clone(&barrier);
            scope.spawn(move || {
                let pool = shared.read();
                let view = pool
                    .open_read_view(tid, ScopeId(2), ReadWatermark::new(Epoch(1), TabletSeq(1)))
                    .expect("read view");
                barrier.wait();
                let rows = view
                    .query_series_samples(s1, TimeRange::inclusive(0, 5_000).expect("r"))
                    .expect("query");
                assert_eq!(rows.len(), 1);
            });
        }
    });

    // OnlineMaintenance::step works directly on RwLock<PersistentTabletPool<...>>.
    let mut maint = OnlineMaintenance::default();
    let step = maint
        .step(shared.as_ref())
        .expect("online maintenance on RwLock");
    assert_eq!(step.checkpoint_parts, 1);
    assert_eq!(step.checkpoint_rows, 1);

    // Fence and epoch transitions propagate to fence_snapshot immediately.
    shared
        .write()
        .fence_tablet(tid, Epoch(2))
        .expect("fence tablet");
    let fenced = fences.get(tid).expect("fenced snapshot");
    assert_eq!(fenced.fenced_epoch, Epoch(2));
    assert_eq!(fenced.role, TabletRole::FencedIsolate);

    shared.write().remove_tablet(tid).expect("remove tablet");
    assert!(fences.get(tid).is_none());
    assert!(fences.watermarks().is_empty());
}

/// Regression: an unlocked WAL flush returning `WalFlushMeta` that still references a closed WAL
/// segment reclaimed & unlinked by concurrent `OnlineMaintenance` must NEVER resurrect the deleted
/// segment into `published_closed_segments` / `MANIFEST` and break cold recovery.
#[test]
fn concurrent_wal_reclaim_cannot_be_resurrected_by_inflight_publish() {
    let root = Path::new("/wal-reclaim-race");
    let fs = CrashFs::new();
    fs.mkdir(root).expect("mkdir");
    let clock = Arc::new(SimClock::new(10_000));
    let cfg = TabletPoolConfig {
        max_wal_segment_bytes: 4096,
        ..TabletPoolConfig::default()
    };
    let mut pool =
        PersistentTabletPool::open(fs.clone(), root, Arc::clone(&clock), cfg).expect("open pool");
    let tid = TabletId(1);
    register_primary(&mut pool, tid, SlotRange::new(0, 63).expect("range"));
    let def = series_def(0, 1, "h1");
    let sid = def.series_id;

    // Seed enough committed batches to rotate at least one closed WAL segment (`wal-0000000000000001.log`).
    for i in 1..=25u64 {
        let batch = make_sub_batch(
            tid,
            u128::from(i),
            (i == 1).then(|| def.clone()),
            sid,
            (i as i64) * 1_000,
            i as f64,
        );
        let (out, _) = pool.submit_node_write_batch_for_replicate(batch, &[]);
        assert!(out.results[0].is_ok());
        pool.advance_committed_batch(&[(tid, Epoch(1), TabletSeq(i))])
            .expect("commit seed");
    }
    assert!(
        !pool.closed_wal_segments().is_empty(),
        "expected at least one closed WAL segment before maintenance"
    );

    let shared = Arc::new(parking_lot::RwLock::new(pool));
    let mut maint = OnlineMaintenance::default();

    // Prepare an unlocked WAL write (batch 26) and complete its WAL flush outside the pool lock,
    // capturing `stale_meta` while the older closed segment is still present in `closed_segments`.
    let (flush, tentative_results, wal_sync_ops) =
        match shared.write().prepare_node_write_batch_for_replicate(
            make_sub_batch(tid, 26, None, sid, 26_000, 26.0),
            &[],
        ) {
            PreparedWriteBatch::Pending {
                flush,
                tentative_results,
                wal_sync_ops,
            } => (flush, tentative_results, wal_sync_ops),
            PreparedWriteBatch::Immediate(_, _) => panic!("expected pending write batch"),
        };
    let (stale_meta, extracted) = flush.flush_durable_for_replicate().expect("flush batch 26");
    let before_reclaim: Vec<u64> = stale_meta
        .closed_segments
        .iter()
        .map(|seg| seg.span.segment_seq)
        .collect();
    assert!(!before_reclaim.is_empty());

    // Now run OnlineMaintenance BEFORE batch 26 calls `publish_wal_up_to(&stale_meta)`.
    // Maintenance checkpoints committed rows 1..=25 and reclaims & unlinks closed segments covered
    // by the manifest cut while `active_segment_seq` remains unchanged (pending_wal_queue non-empty).
    let s1 = maint
        .step(shared.as_ref())
        .expect("checkpoint + reclaim step");
    assert!(s1.checkpoint_parts >= 1);
    assert!(
        s1.wal_segments_unlinked >= 1,
        "expected online maintenance to unlink at least one closed WAL segment"
    );
    let surviving_after_reclaim: Vec<u64> = shared
        .read()
        .closed_wal_segments()
        .iter()
        .map(|seg| seg.span.segment_seq)
        .collect();
    assert!(surviving_after_reclaim.len() < before_reclaim.len());

    // Now batch 26 finishes publishing using the older `stale_meta`.
    let (out, _) = shared.write().finish_prepared_write_batch(
        tentative_results,
        wal_sync_ops,
        Ok((stale_meta, extracted)),
    );
    assert!(out.results[0].is_ok());

    // Verify no unlinked WAL segment was resurrected into `published_closed_segments`.
    let after_publish: Vec<u64> = shared
        .read()
        .closed_wal_segments()
        .iter()
        .map(|seg| seg.span.segment_seq)
        .collect();
    for seq in &after_publish {
        assert!(
            surviving_after_reclaim.contains(seq)
                || *seq > *before_reclaim.iter().max().unwrap_or(&0),
            "unlinked WAL segment {seq} was resurrected into published_closed_segments"
        );
    }

    // Commit batch 26, publish another manifest, and verify cold reopen succeeds cleanly.
    shared
        .write()
        .advance_committed_batch(&[(tid, Epoch(1), TabletSeq(26))])
        .expect("commit 26");
    let _ = maint
        .step(shared.as_ref())
        .expect("post-publish maintenance");

    let poison_flag = shared.read().poisoned_handle();
    assert!(!poison_flag.load(Ordering::Acquire));

    drop(shared);
    let reopened = PersistentTabletPool::open(fs, root, clock, cfg)
        .expect("reopen must not fail on resurrected missing WAL segment");
    let view = reopened
        .open_read_view(tid, ScopeId(2), ReadWatermark::new(Epoch(1), TabletSeq(26)))
        .expect("read view");
    let rows = view
        .query_series_samples(sid, TimeRange::inclusive(0, 30_000).expect("range"))
        .expect("query");
    assert_eq!(rows.len(), 26);
}

#[test]
fn poisoned_handle_mirrors_poison_state_lock_free() {
    let root = Path::new("/poison-mirror");
    let fs = CrashFs::new();
    fs.mkdir(root).expect("mkdir");
    let clock = Arc::new(SimClock::new(1_000));
    let pool = PersistentTabletPool::open(fs, root, clock, TabletPoolConfig::default())
        .expect("open pool");
    let flag = pool.poisoned_handle();
    let shared = Arc::new(parking_lot::RwLock::new(pool));
    assert!(!flag.load(Ordering::Acquire));
    {
        let mut guard = shared.write();
        guard.poison_on_wal_error();
        // Readable lock-free even while exclusive write guard is held!
        assert!(flag.load(Ordering::Acquire));
    }
    assert!(shared.read().is_poisoned());
}

mod identity_pages {
    use super::*;
    use hourwing_faultfs::RealFs;

    type Pool = PersistentTabletPool<RealFs, SimClock>;
    const TABLET: TabletId = TabletId(1);
    const BASE: u64 = 2_048;
    // Request the tail even before commit so the store must enforce the watermark.
    const REQUEST: ReadWatermark = ReadWatermark::new(Epoch(1), TabletSeq(2));

    fn open(root: &Path) -> Pool {
        let cfg = TabletPoolConfig {
            label_cache_bytes: Some(0), // Use the minimum paging threshold.
            max_wal_segment_bytes: 4 << 20,
            ..TabletPoolConfig::default()
        };
        PersistentTabletPool::open(RealFs::default(), root, Arc::new(SimClock::new(1_000)), cfg)
            .expect("open real store")
    }

    fn definition(local: u64) -> SeriesDef {
        series_def(0, local, &format!("h{local}"))
    }

    // A single WAL write reaches the threshold without thousands of syncs.
    fn seed(root: &Path) -> Mutex<Pool> {
        let mut pool = open(root);
        pool.enable_catalog_v2();
        register_primary(&mut pool, TABLET, SlotRange::new(0, 63).expect("range"));
        let first = definition(1);
        let sid = first.series_id;
        let mut batch = make_sub_batch(TABLET, 1, Some(first), sid, 1_000, 1.0);
        let sub = &mut batch.sub_batches[0];
        for local in 2..=BASE {
            let def = definition(local);
            sub.samples
                .push((def.series_id, 1_000, SampleValue::Float(local as f64)));
            sub.series_defs.push(def);
        }
        let out = pool.submit_node_write_batch(batch);
        assert_eq!(
            out.results[0].as_ref().expect("seed").receipt.tablet_seq,
            TabletSeq(1)
        );
        assert_eq!(pool.identity_page_stats(), (0, 0, 0));
        Mutex::new(pool)
    }

    fn assert_view(view: &impl CommittedReadView, committed: u64) {
        assert_eq!(view.watermark().committed_seq, TabletSeq(committed));
        let visible = view.visible_series();
        let count = match committed {
            0 => 0,
            1 => BASE,
            2 => BASE + 1,
            _ => unreachable!(),
        };
        assert_eq!(visible.len() as u64, count);
        for local in [1, BASE, BASE + 1] {
            let mut expected = definition(local);
            let seq = if local <= BASE { 1 } else { 2 };
            expected.first_origin = OriginSeq::new(Epoch(1), TabletSeq(seq), 0);
            let rows = view
                .query_series_samples(expected.series_id, TimeRange::inclusive(0, 3_000).unwrap())
                .expect("query");
            if seq <= committed {
                assert!(visible.contains(&expected));
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].timestamp_ms, seq as i64 * 1_000);
                assert_eq!(rows[0].value, SampleValue::Float(local as f64));
            } else {
                assert!(!visible.iter().any(|d| d.series_id == expected.series_id));
                assert!(rows.is_empty());
            }
        }
    }

    fn assert_state(pool: &mut Pool, durable: u64, committed: u64) {
        let fence = pool.tablet_fence_state(TABLET).expect("fence");
        assert_eq!(fence.durable_seq, TabletSeq(durable));
        assert_eq!(fence.committed_seq, TabletSeq(committed));
        let (allocator, directory) = pool.primary_allocator_and_directory_mut(TABLET).unwrap();
        for (local, seq) in [(BASE, 1), (BASE + 1, 2)] {
            let mut def = definition(local);
            def.first_origin = OriginSeq::new(Epoch(1), TabletSeq(seq), 0);
            let sid = def.series_id;
            let expected = (seq <= durable).then_some(def);
            assert_eq!(directory.get(sid), expected);
            assert_eq!(allocator.get(sid), expected);
        }
        let view = pool
            .open_read_view(TABLET, ScopeId(2), REQUEST)
            .expect("read view");
        assert_view(&view, committed);
    }

    #[test]
    fn pending_commit_allows_both_indexes_to_seal_without_advancing_visibility() {
        let temp = tempfile::tempdir().unwrap();
        let shared = seed(temp.path());
        let mut maint = OnlineMaintenance::default();
        let allocator_snapshot = || {
            shared
                .lock()
                .primary_allocator_and_directory_mut(TABLET)
                .unwrap()
                .0
                .clone()
        };
        let heap = allocator_snapshot();
        assert_eq!(heap.paged_identities(), 0);
        let pinned = shared
            .lock()
            .open_read_view(TABLET, ScopeId(2), REQUEST)
            .unwrap();
        assert_view(&pinned, 0);
        let PreparedCommitAdvance::Pending(flush) = shared
            .lock()
            .prepare_advance_committed_batch(&[(TABLET, Epoch(1), TabletSeq(1))])
            .expect("prepare commit")
        else {
            panic!("expected pending commit");
        };
        let meta = flush.flush_durable().expect("sync commit");
        let step = maint.step(&shared).expect("maintenance before publish");
        assert!(!step.busy);
        assert_eq!(step.checkpoint_rows, 0);
        // Both indexes may move the same prefix while the commit is pending.
        // This must neither move the read watermark nor invalidate the reader.
        assert_eq!(shared.lock().identity_page_stats(), (BASE, BASE, 0));
        assert_eq!(heap.paged_identities(), 0);
        assert_eq!(allocator_snapshot(), heap);
        assert_state(&mut shared.lock(), 1, 0);
        assert_view(&pinned, 0);

        shared.lock().publish_wal_up_to(&meta);
        assert_eq!(shared.lock().identity_page_stats(), (BASE, BASE, 0));
        assert_eq!(allocator_snapshot(), heap);
        assert_state(&mut shared.lock(), 1, 1);
        assert_view(&pinned, 0);
        let step = maint.step(&shared).expect("maintenance after publish");
        assert_eq!(step.checkpoint_rows, BASE as usize);
        assert_eq!(shared.lock().identity_page_stats(), (BASE, BASE, 0));
        assert_state(&mut shared.lock(), 1, 1);
        assert_view(&pinned, 0);
    }

    #[test]
    fn paging_during_pending_write_preserves_pins_and_recovers_wal_tail() {
        let temp = tempfile::tempdir().unwrap();
        let shared = seed(temp.path());
        shared
            .lock()
            .advance_committed_batch(&[(TABLET, Epoch(1), TabletSeq(1))])
            .expect("commit seed");
        let tail = definition(BASE + 1);
        let sid = tail.series_id;
        let PreparedWriteBatch::Pending {
            flush,
            tentative_results,
            wal_sync_ops,
        } = shared.lock().prepare_node_write_batch_for_replicate(
            make_sub_batch(TABLET, 2, Some(tail), sid, 2_000, (BASE + 1) as f64),
            &[],
        )
        else {
            panic!("expected pending write");
        };

        // The new definition forked both indexes. Pin just the live heap directory.
        let heap = shared.lock().series_directories().pop().unwrap();
        let mut maint = OnlineMaintenance::default();
        let step = maint.step(&shared).expect("checkpoint published prefix");
        assert!(step.manifest_published);
        assert_eq!(step.checkpoint_rows, BASE as usize);
        assert_eq!(shared.lock().identity_page_stats(), (BASE, BASE, 0));
        assert_eq!(heap.paged_identities(), 0);
        assert!(heap.get(sid).is_none());
        assert_state(&mut shared.lock(), 1, 1);

        let synced = flush.flush_durable_for_replicate();
        assert!(
            synced.is_ok(),
            "WAL sync failed: {:?}",
            synced.as_ref().err()
        );
        maint
            .step(&shared)
            .expect("maintain while the old heap remains pinned");
        assert_eq!(shared.lock().identity_page_stats(), (BASE, BASE, 0));
        assert_state(&mut shared.lock(), 1, 1);
        let paged = shared.lock().series_directories().pop().unwrap();
        let old_view = shared
            .lock()
            .open_read_view(TABLET, ScopeId(2), REQUEST)
            .expect("pin committed view");

        let (out, _) =
            shared
                .lock()
                .finish_prepared_write_batch(tentative_results, wal_sync_ops, synced);
        assert_eq!(
            out.results[0].as_ref().expect("publish").receipt.tablet_seq,
            TabletSeq(2)
        );
        assert_state(&mut shared.lock(), 2, 1);
        shared
            .lock()
            .advance_committed_batch(&[(TABLET, Epoch(1), TabletSeq(2))])
            .expect("commit tail");
        assert_state(&mut shared.lock(), 2, 2);
        assert_view(&old_view, 1);
        assert!(paged.get(sid).is_none());
        assert_eq!(paged.len(), BASE as usize);
        assert_eq!(heap.paged_identities(), 0);
        assert!(heap.all_defs().eq(paged.all_defs()));
        drop(old_view);
        drop(shared);

        // Reopen without another checkpoint. The catalog supplies the base and WAL supplies seq 2.
        let mut reopened = open(temp.path());
        assert_eq!(
            reopened
                .tablet_fence_state(TABLET)
                .unwrap()
                .checkpoint_cut_seq,
            TabletSeq(1)
        );
        let (directory, allocator, failures) = reopened.identity_page_stats();
        assert!((BASE..=BASE + 1).contains(&directory));
        assert_eq!((allocator, failures), (BASE + 1, 0));
        assert_state(&mut reopened, 2, 2);
        for local in [BASE, BASE + 1] {
            let def = definition(local);
            let (resolved, fresh) = reopened
                .allocate_series(
                    TABLET,
                    ScopeId(2),
                    SlotId(0),
                    def.canonical_labels,
                    OriginSeq::ZERO,
                )
                .unwrap();
            assert!(!fresh);
            assert_eq!(resolved.series_id, def.series_id);
        }
        let last = definition(BASE);
        assert_eq!(
            paged.get(last.series_id).unwrap().canonical_labels,
            last.canonical_labels
        );
        assert!(paged.get(sid).is_none());
        assert_eq!(heap.paged_identities(), 0);
        assert!(heap.all_defs().eq(paged.all_defs()));
    }
}
