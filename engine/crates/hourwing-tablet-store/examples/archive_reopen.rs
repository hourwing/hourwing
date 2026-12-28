// SPDX-License-Identifier: Apache-2.0
//! From engine/: cargo run --offline --locked -p hourwing-tablet-store --example archive_reopen
//! One local primary, fixed data time and private temporary directories. No network.
//! Clean shutdown and reopen in one process. Both L1 originals stay in the pool.
//! Only the separate read directory omits the archived file. No local reclamation.

use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::{
    CanonicalLabel, CoverageManifest, Epoch, NodeWriteBatch, OriginSeq, ReadWatermark, SampleValue,
    ScopeGroupId, ScopeId, SimClock, SlotId, SlotRange, SubBatchId, TabletId, TabletRegistration,
    TabletRole, TabletStorageEngine, TabletWriteSubBatch, TimeRange,
};
use hourwing_tablet_store::{
    l1_part::{
        cold::{
            ArchiveBudget, ArchiveEvent, ArchiveOutcome, ArchiveRoutes, ArchiveStop, ArchivedPart,
            ColdTier, DirectoryObjects,
        },
        tiered_read::{L1Window, L1WindowReader, WindowLimits},
    },
    l1_part_filename, OnlineMaintenance, PersistentTabletPool, TabletPoolConfig,
};
use parking_lot::Mutex;
use sha2::{Digest, Sha256};
use std::{fs, path::Path, sync::Arc, thread, time::Duration};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
type Pool = Mutex<PersistentTabletPool<RealFs, SimClock>>;
type Tier = ColdTier<DirectoryObjects>;
type Routes<'a> = ArchiveRoutes<'a, DirectoryObjects, SimClock, Pool, true>;

const TABLET: TabletId = TabletId(1);
const SCOPE: ScopeId = ScopeId(7);
const EPOCH: Epoch = Epoch(1);
const NOW_MS: i64 = 120_000;
const AGE_MS: u64 = 60_000;
const CUTOFF: i64 = NOW_MS - AGE_MS as i64;
const POINTS: [(i64, f64); 2] = [(CUTOFF - 1, 21.5), (CUTOFF, 22.0)];
const BUDGET: ArchiveBudget = ArchiveBudget {
    parts: 2,
    bytes: 1 << 20,
};

fn open(store: &Path, objects: &Path) -> Result<(Pool, Tier)> {
    let pool = PersistentTabletPool::open(
        RealFs::default(),
        store,
        Arc::new(SimClock::default()),
        TabletPoolConfig::default(),
    )?;
    let tier = ColdTier::start_with_cache_stats(DirectoryObjects::open(objects)?, BUDGET.bytes, 0)?
        .with_object_stats();
    Ok((Mutex::new(pool), tier))
}

fn write_and_seal(pool: &Pool) -> Result<L1Window> {
    let slots = SlotRange::new(0, 63)?;
    let group = ScopeGroupId::SHARED;
    pool.lock().register_tablet(TabletRegistration::standard(
        group,
        TABLET,
        slots,
        EPOCH,
        TabletRole::Primary,
        CoverageManifest::new_full(group, TABLET, slots, EPOCH),
    ))?;
    let mut maintenance = OnlineMaintenance::default();
    for (ts, value) in POINTS {
        let mut db = pool.lock();
        let metric = "room_temperature_celsius";
        let (def, new) = db.allocate_series(
            TABLET,
            SCOPE,
            SlotId(1),
            vec![CanonicalLabel::new("__name__", metric)?],
            OriginSeq::ZERO,
        )?;
        let payload_sha256 = Sha256::digest(format!("{metric} {value} {ts}")).into();
        let mut writes = db.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![TabletWriteSubBatch {
                tablet_id: TABLET,
                epoch: EPOCH,
                scope_id: SCOPE,
                sub_batch_id: SubBatchId::derive(&payload_sha256, group, TABLET),
                payload_sha256,
                samples: vec![(def.series_id, ts, SampleValue::Float(value))],
                series_defs: if new { vec![def] } else { Vec::new() },
                exemplars: Vec::new(),
            }],
        });
        let ack = writes.results.pop().ok_or("missing write reply")??;
        let seq = ack.receipt.tablet_seq;
        assert_eq!(writes.wal_sync_ops, 1);
        db.advance_committed_seq(TABLET, EPOCH, seq)?;
        drop(db);

        // Checkpoint and split each committed write separately, before any L1 merge.
        let checkpoint = maintenance.step_at_wall_ms(pool, NOW_MS)?;
        assert_eq!(checkpoint.checkpoint_rows, 1);
        let split = maintenance.step_at_wall_ms(pool, NOW_MS)?;
        assert_eq!(split.l0_splits, 1);
        println!("committed seq={} {metric} ts_ms={ts} value={value}", seq.0);
    }
    let db = pool.lock();
    assert!(db.l0_part_ids(TABLET)?.is_empty());
    assert_eq!(db.l1_parts(TABLET)?.len(), 2);
    Ok(L1Window {
        tablet_id: TABLET,
        scope_id: SCOPE,
        range: TimeRange::inclusive(CUTOFF - 1, CUTOFF)?,
        watermark: ReadWatermark::new(EPOCH, db.tablet_fence_state(TABLET)?.committed_seq),
    })
}

fn routes<'a>(pool: &'a Pool, tier: &'a Tier) -> hourwing_tablet_contract::Result<Routes<'a>> {
    let authorized = &[(TABLET, SCOPE)];
    ArchiveRoutes::new_incremental(tier, pool, authorized, BUDGET, BUDGET, &[BUDGET])
}

// Both the driver and restart probe can block on object I/O. Join outside the pool lock.
fn on_worker<T: Send>(job: impl FnOnce() -> T + Send) -> T {
    thread::scope(|scope| scope.spawn(job).join().expect("archive thread panicked"))
}

// One route, at most one admission per turn. Stop at admission so the driver
// still owes us the completion when it starts draining.
fn run_and_drain(routes: &mut Routes<'_>) -> Result<Option<ArchivedPart>> {
    let stop = ArchiveStop::default();
    let mut turn = None;
    let mut completion = None;
    on_worker(|| {
        routes.run_background(
            || NOW_MS,
            AGE_MS,
            Duration::from_millis(10),
            &stop,
            |event| match event {
                ArchiveEvent::Round(round) => {
                    stop.request_stop();
                    turn = Some(round);
                }
                ArchiveEvent::Completion(done) => completion = Some(done),
            },
        )
    })?;
    let turn = turn.ok_or("archive driver skipped its turn")?;
    let round = turn.result?;
    assert!(
        !round.busy && turn.deferred == 0 && round.failed == 0 && round.too_large == 0,
        "{round:?}"
    );
    assert_eq!(round.queued.parts, usize::from(completion.is_some()));
    assert_eq!(routes.in_flight()?, ArchiveBudget::default());
    let Some(done) = completion else {
        assert!(!round.more);
        return Ok(None);
    };
    assert_eq!(done.meta.time_window.max_ts, CUTOFF - 1);
    match done.outcome {
        ArchiveOutcome::Archived(receipt) => Ok(Some(receipt)),
        other => Err(format!("archive failed: {other:?}").into()),
    }
}

fn main() -> Result<()> {
    let store = tempfile::tempdir()?;
    let objects = tempfile::tempdir()?;
    let (window, committed, name) = {
        let (pool, tier) = open(store.path(), objects.path())?;
        let window = write_and_seal(&pool)?;
        let committed = pool.lock().query_scope_window_with_quota(
            TABLET,
            SCOPE,
            window.watermark,
            window.range,
            1,
        )?;
        let mut driver = routes(&pool, &tier)?;
        let receipt = run_and_drain(&mut driver)?.ok_or("no expired part")?;
        let stats = tier.object_stats().ok_or("missing archive stats")?;
        assert_eq!(stats.archive_receipts, 1);
        assert_eq!(stats.archive_puts.attempts, 1);
        assert_eq!(stats.archive_gets.attempts, 1);
        assert_eq!(stats.archive_verified_bytes, receipt.bytes() as u64);
        let name = receipt.object_name();
        println!(
            "drained cutoff_ms={CUTOFF} object={name} puts={} verify_gets={} bytes={}",
            stats.archive_puts.attempts, stats.archive_gets.attempts, stats.archive_verified_bytes
        );
        (window, committed, name)
    };

    // Only the comparison data survives shutdown. Rediscover the parts on disk.
    let (pool, tier) = open(store.path(), objects.path())?;
    let seq = pool.lock().tablet_fence_state(TABLET)?.committed_seq;
    assert_eq!(seq, window.watermark.committed_seq);
    let mut parts = pool.lock().l1_parts(TABLET)?;
    parts.sort_by_key(|part| part.time_window.max_ts);
    let [cold, hot] = parts.as_slice() else {
        return Err("expected two sealed parts after reopen".into());
    };
    assert_eq!(hot.time_window.max_ts, CUTOFF);
    let mut driver = routes(&pool, &tier)?;
    let (meta, receipt) =
        on_worker(|| driver.recheck_part(TABLET, SCOPE, cold.part_id, CUTOFF - 1))?;
    assert_eq!(&meta, cold);
    assert_eq!(receipt.object_name(), name);
    assert!(run_and_drain(&mut driver)?.is_none());
    let stats = tier.object_stats().ok_or("missing recovery stats")?;
    assert_eq!(stats.archive_puts.attempts, 0);
    assert_eq!(stats.recovery_receipts, 1);
    assert_eq!(stats.recovery_gets.attempts, 1);
    assert_eq!(stats.recovery_verified_bytes, receipt.bytes() as u64);
    println!(
        "reopened seq={} puts={} recovery_gets={} bytes={}",
        seq.0,
        stats.archive_puts.attempts,
        stats.recovery_gets.attempts,
        stats.recovery_verified_bytes
    );

    // Make a private hot-only projection. Keep the trusted catalog and originals intact.
    let local = tempfile::tempdir()?;
    let file = l1_part_filename(hot.part_id);
    fs::copy(store.path().join(&file), local.path().join(&file))?;
    let limits = WindowLimits {
        max_parts: 2,
        max_part_bytes: BUDGET.bytes,
        max_backfill_bytes: BUDGET.bytes,
        max_selected_rows: 2,
        max_payload_bytes: BUDGET.bytes,
        max_series_quota: 1,
    };
    let mut reader = L1WindowReader::new(local.path(), &tier, &parts, window, limits)?;
    reader.allow_archive(store.path(), cold.part_id, &receipt)?;
    let read = reader.query_window(window)?;
    let cache = tier.cache_stats().ok_or("missing read stats")?;
    assert_eq!((read.local_parts, read.archived_parts), (1, 1));
    assert_eq!(read.backfill_bytes, receipt.bytes());
    assert_eq!(cache.object_gets, 1);
    assert_eq!(cache.fetched_bytes, receipt.bytes() as u64);
    assert_eq!(read.samples.series_samples, committed.series_samples);
    let mut series = read.samples.series_samples.values();
    let rows = series.next().ok_or("empty window")?;
    assert!(series.next().is_none());
    assert_eq!(rows.len(), POINTS.len());
    for (row, (ts, value)) in rows.iter().zip(POINTS) {
        assert_eq!(row.timestamp_ms, ts);
        assert_eq!(row.value, SampleValue::Float(value));
    }
    println!(
        "verified local={} archived={} query_gets={} bytes={} samples={rows:?}",
        read.local_parts, read.archived_parts, cache.object_gets, cache.fetched_bytes
    );
    Ok(())
}
