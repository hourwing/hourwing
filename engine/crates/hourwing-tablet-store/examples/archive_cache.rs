// SPDX-License-Identifier: Apache-2.0
//! From engine/:
//!   cargo run --offline --locked -p hourwing-tablet-store --example archive_cache
//!   cargo run --offline --locked -p hourwing-tablet-store --example archive_cache -- --resize
//!   cargo run --offline --locked -p hourwing-tablet-store --example archive_cache -- --scan
//! One local primary, fixed data time, and private temporary directories. No network.
//! Default mode seals and archives three independent real L1 parts into DirectoryObjects, then
//! compares cold read, repeated cache hit, over-capacity eviction + reread, and a zero-cache
//! control while reconciling every round against the original committed samples.
//! `--resize` mode reuses the same pool, DirectoryObjects, and single ColdTier to demonstrate
//! cached hit, online shrink to 0 (`set_cache_budget(0)`), zero-budget bypass, budget restore,
//! refill, and post-restore cache hit savings.
//! `--scan` mode reuses the same real sealed parts, DirectoryObjects, and receipts on two
//! independent cold-start tiers with equal single-part cache capacity (`warm A -> scan B/C ->
//! reread A`), comparing ordinary `L1WindowReader::query_window` against
//! `L1WindowReader::query_window_no_admit`, verifying non-retention on B/C rescan, point-by-point
//! and watermark consistency, and that hard read-budget memory pressure still applies.
//!
//! Boundaries:
//! - Counts reflect local DirectoryObjects GET calls and verified client body bytes, never
//!   process RSS, OS allocator reclamation, or remote object-store latency, network traffic,
//!   billing, or throughput.
//! - Cache eviction and `set_cache_budget(0)` drop only ColdTier's cache residency reference;
//!   any caller still holding an L1PartReader keeps its Arc-backed body pinned in memory until
//!   that reader is dropped.
//! - `query_window_no_admit` skips cache admission on miss without counting a budget bypass,
//!   but any configured hard body/read budget still applies until each reader drops and can
//!   still evict idle cached entries or reject reads under memory pressure.

#![forbid(unsafe_code)]
#![deny(clippy::unwrap_used)]

#[path = "archive_cache/resize.rs"]
mod resize;
#[path = "archive_cache/scan.rs"]
mod scan;

use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::{
    CanonicalLabel, CoverageManifest, Epoch, NodeWriteBatch, OriginSeq, ReadWatermark, SampleValue,
    ScopeGroupId, ScopeId, SimClock, SingleScopePartMeta, SlotId, SlotRange, SubBatchId, TabletId,
    TabletRegistration, TabletRole, TabletStorageEngine, TabletWriteSubBatch, TimeRange,
};
use hourwing_tablet_store::{
    l1_part::{
        cold::{
            ArchiveBudget, ArchiveEvent, ArchiveOutcome, ArchiveRoutes, ArchiveStop, ArchivedPart,
            ColdCacheStats, ColdTier, DirectoryObjects,
        },
        tiered_read::{L1Window, L1WindowReader, WindowLimits},
    },
    l1_part_filename, OnlineMaintenance, PersistentTabletPool, TabletPoolConfig,
    WindowQueryOutcome,
};
use parking_lot::Mutex;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fmt::Display, fs, path::Path, sync::Arc, thread, time::Duration};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
type Pool = Mutex<PersistentTabletPool<RealFs, SimClock>>;
type Tier = ColdTier<DirectoryObjects>;
type Routes<'a> = ArchiveRoutes<'a, DirectoryObjects, SimClock, Pool, true>;

const TABLET: TabletId = TabletId(1);
const SCOPE: ScopeId = ScopeId(7);
const EPOCH: Epoch = Epoch(1);
const METRIC: &str = "room_temperature_celsius";
const DAY_MS: i64 = 86_400_000;
const STEP_MS: i64 = 60_000;
// Space blocks by 8 days (> 7-day Small-tier t_max_ms) so OnlineMaintenance seals
// each committed batch into an independent L1 part without merging adjacent blocks.
const BLOCKS: [[(i64, f64); 2]; 3] = [
    [(DAY_MS, 18.5), (DAY_MS + STEP_MS, 19.0)],
    [(9 * DAY_MS, 20.5), (9 * DAY_MS + STEP_MS, 21.0)],
    [(17 * DAY_MS, 22.5), (17 * DAY_MS + STEP_MS, 23.0)],
];
const NOW_MS: i64 = 25 * DAY_MS;
const AGE_MS: u64 = 86_400_000;
const CUTOFF_MS: i64 = NOW_MS - DAY_MS;
const MAX_PART_BYTES: usize = 1 << 20;
const WORK_BUDGET: ArchiveBudget = ArchiveBudget {
    parts: 2,
    bytes: MAX_PART_BYTES,
};
const RECORD_BUDGET: ArchiveBudget = ArchiveBudget {
    parts: 4,
    bytes: MAX_PART_BYTES,
};

struct WindowSpec<'a> {
    label: &'a str,
    window: L1Window,
    committed: WindowQueryOutcome,
    points: Vec<(i64, f64)>,
    archived_parts: usize,
    backfill_bytes: usize,
}

#[derive(Clone, Copy, Debug)]
struct RoundExpectation {
    gets: u64,
    fetched_bytes: u64,
    hits: u64,
    evictions: u64,
    evicted_bytes: u64,
    bypasses: u64,
    bypassed_bytes: u64,
    resident_parts: usize,
    resident_bytes: usize,
}

#[derive(Clone, Copy, Debug)]
struct CacheDelta {
    gets: u64,
    fetched_bytes: u64,
    hot_hits: u64,
    total_hits: u64,
    evictions: u64,
    evicted_bytes: u64,
    bypasses: u64,
    bypassed_bytes: u64,
    after: ColdCacheStats,
}

fn ensure(cond: bool, msg: impl Display) -> Result<()> {
    if cond {
        Ok(())
    } else {
        Err(msg.to_string().into())
    }
}

fn open_pool(store: &Path) -> Result<Pool> {
    let pool = PersistentTabletPool::open(
        RealFs::default(),
        store,
        Arc::new(SimClock::default()),
        TabletPoolConfig::default(),
    )?;
    Ok(Mutex::new(pool))
}

fn open_tier(objects: &Path, cache_bytes: usize) -> Result<Tier> {
    Ok(ColdTier::start_with_cache_stats(
        DirectoryObjects::open(objects)?,
        MAX_PART_BYTES,
        cache_bytes,
    )?
    .with_object_stats())
}

fn write_and_seal(pool: &Pool) -> Result<(Vec<SingleScopePartMeta>, ReadWatermark)> {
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
    for (block_idx, points) in BLOCKS.iter().enumerate() {
        let mut db = pool.lock();
        let (def, is_new) = db.allocate_series(
            TABLET,
            SCOPE,
            SlotId(1),
            vec![CanonicalLabel::new("__name__", METRIC)?],
            OriginSeq::ZERO,
        )?;
        let series_id = def.series_id;
        let payload_sha256: [u8; 32] =
            Sha256::digest(format!("{METRIC} block={block_idx} points={points:?}")).into();
        let samples = points
            .iter()
            .map(|&(ts, value)| (series_id, ts, SampleValue::Float(value)))
            .collect();
        let mut writes = db.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![TabletWriteSubBatch {
                tablet_id: TABLET,
                epoch: EPOCH,
                scope_id: SCOPE,
                sub_batch_id: SubBatchId::derive(&payload_sha256, group, TABLET),
                payload_sha256,
                samples,
                series_defs: if is_new { vec![def] } else { Vec::new() },
                exemplars: Vec::new(),
            }],
        });
        let ack = writes.results.pop().ok_or("missing write reply")??;
        let seq = ack.receipt.tablet_seq;
        ensure(
            writes.wal_sync_ops == 1,
            format!("expected 1 WAL sync op, got {}", writes.wal_sync_ops),
        )?;
        db.advance_committed_seq(TABLET, EPOCH, seq)?;
        drop(db);

        let checkpoint = maintenance.step_at_wall_ms(pool, NOW_MS)?;
        ensure(
            checkpoint.checkpoint_rows == points.len() && checkpoint.l1_merges == 0,
            format!(
                "unexpected checkpoint for block {block_idx}: rows={} merges={}",
                checkpoint.checkpoint_rows, checkpoint.l1_merges
            ),
        )?;
        let split = maintenance.step_at_wall_ms(pool, NOW_MS)?;
        ensure(
            split.l0_splits == 1 && split.l1_merges == 0,
            format!(
                "unexpected L0 split for block {block_idx}: splits={} merges={}",
                split.l0_splits, split.l1_merges
            ),
        )?;
    }

    let db = pool.lock();
    ensure(
        db.l0_part_ids(TABLET)?.is_empty(),
        "expected no remaining L0 parts after sealing",
    )?;
    let mut parts = db.l1_parts(TABLET)?;
    parts.sort_by_key(|part| (part.time_window.min_ts, part.part_id));
    ensure(
        parts.len() == BLOCKS.len(),
        format!(
            "expected {} sealed L1 parts, got {}",
            BLOCKS.len(),
            parts.len()
        ),
    )?;
    for (idx, (part, points)) in parts.iter().zip(BLOCKS.iter()).enumerate() {
        let expected_range = TimeRange::inclusive(points[0].0, points[points.len() - 1].0)?;
        ensure(
            part.time_window == expected_range && part.sample_count == points.len() as u64,
            format!("sealed part {idx} metadata mismatch: {part:?}"),
        )?;
        if idx > 0 {
            ensure(
                parts[idx - 1].part_id < part.part_id,
                format!(
                    "expected ascending L1 part_id order, got {} then {}",
                    parts[idx - 1].part_id,
                    part.part_id
                ),
            )?;
        }
    }
    let watermark = ReadWatermark::new(EPOCH, db.tablet_fence_state(TABLET)?.committed_seq);
    Ok((parts, watermark))
}

fn routes<'a>(pool: &'a Pool, tier: &'a Tier) -> hourwing_tablet_contract::Result<Routes<'a>> {
    let authorized = &[(TABLET, SCOPE)];
    ArchiveRoutes::new_incremental(
        tier,
        pool,
        authorized,
        WORK_BUDGET,
        RECORD_BUDGET,
        &[RECORD_BUDGET],
    )
}

fn on_worker<T: Send>(job: impl FnOnce() -> T + Send) -> Result<T> {
    thread::scope(|scope| {
        scope
            .spawn(job)
            .join()
            .map_err(|_| Box::<dyn std::error::Error>::from("archive thread panicked"))
    })
}

fn run_and_drain(routes: &mut Routes<'_>) -> Result<Option<(SingleScopePartMeta, ArchivedPart)>> {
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
    })??;
    let turn = turn.ok_or("archive driver skipped its turn")?;
    let round = turn.result?;
    ensure(
        !round.busy && turn.deferred == 0 && round.failed == 0 && round.too_large == 0,
        format!(
            "unexpected archive round: {round:?} deferred={}",
            turn.deferred
        ),
    )?;
    ensure(
        round.queued.parts == usize::from(completion.is_some()),
        format!(
            "queued parts {} did not match completion present={}",
            round.queued.parts,
            completion.is_some()
        ),
    )?;
    ensure(
        routes.in_flight()? == ArchiveBudget::default(),
        "archive routes still had in-flight jobs after drain",
    )?;
    let Some(done) = completion else {
        ensure(
            !round.more,
            "archive driver reported more work without completion",
        )?;
        return Ok(None);
    };
    ensure(
        done.meta.time_window.max_ts < CUTOFF_MS,
        format!(
            "archived part {} max_ts {} was not before cutoff {CUTOFF_MS}",
            done.meta.part_id, done.meta.time_window.max_ts
        ),
    )?;
    match done.outcome {
        ArchiveOutcome::Archived(receipt) => Ok(Some((done.meta, receipt))),
        other => Err(format!("archive failed for part {}: {other:?}", done.meta.part_id).into()),
    }
}

fn archive_all(
    pool: &Pool,
    tier: &Tier,
    parts: &[SingleScopePartMeta],
) -> Result<Vec<ArchivedPart>> {
    let mut driver = routes(pool, tier)?;
    let mut by_part_id = BTreeMap::new();
    while let Some((meta, receipt)) = run_and_drain(&mut driver)? {
        let part_id = meta.part_id;
        ensure(
            by_part_id.insert(part_id, (meta, receipt)).is_none(),
            format!("duplicate archive completion for part {part_id}"),
        )?;
    }
    ensure(
        by_part_id.len() == parts.len(),
        format!(
            "expected {} archived parts, got {}",
            parts.len(),
            by_part_id.len()
        ),
    )?;
    let mut ordered = Vec::with_capacity(parts.len());
    for part in parts {
        let (meta, receipt) = by_part_id
            .remove(&part.part_id)
            .ok_or_else(|| format!("missing archive receipt for part {}", part.part_id))?;
        ensure(
            &meta == part,
            format!("archived metadata diverged for part {}", part.part_id),
        )?;
        ordered.push(receipt);
    }
    Ok(ordered)
}

fn open_reader<'a>(
    local: &'a Path,
    retained_store: &Path,
    tier: &'a Tier,
    parts: &'a [SingleScopePartMeta],
    receipts: &[ArchivedPart],
    grant: L1Window,
) -> Result<L1WindowReader<'a, DirectoryObjects>> {
    let limits = WindowLimits {
        max_parts: parts.len(),
        max_part_bytes: MAX_PART_BYTES,
        max_backfill_bytes: MAX_PART_BYTES,
        max_selected_rows: (BLOCKS.len() * BLOCKS[0].len()) as u64,
        max_payload_bytes: MAX_PART_BYTES,
        max_series_quota: 1,
    };
    let mut reader = L1WindowReader::new(local, tier, parts, grant, limits)?;
    for (part, receipt) in parts.iter().zip(receipts) {
        reader.allow_archive(retained_store, part.part_id, receipt)?;
    }
    Ok(reader)
}

fn verify_samples(
    stage: &str,
    actual: &WindowQueryOutcome,
    committed: &WindowQueryOutcome,
    expected: &[(i64, f64)],
) -> Result<usize> {
    ensure(
        actual.series_samples == committed.series_samples,
        format!("{stage}: decoded samples diverged from original committed pool"),
    )?;
    let mut series = actual.series_samples.values();
    let rows = series
        .next()
        .ok_or_else(|| format!("{stage}: empty series_samples"))?;
    ensure(
        series.next().is_none(),
        format!(
            "{stage}: expected 1 series, got {}",
            actual.series_samples.len()
        ),
    )?;
    ensure(
        rows.len() == expected.len(),
        format!(
            "{stage}: expected {} samples, got {}",
            expected.len(),
            rows.len()
        ),
    )?;
    for (row, &(ts, value)) in rows.iter().zip(expected) {
        ensure(
            row.timestamp_ms == ts && row.value == SampleValue::Float(value),
            format!(
                "{stage}: sample mismatch got ({}, {:?}) expected ({ts}, Float({value}))",
                row.timestamp_ms, row.value
            ),
        )?;
    }
    Ok(rows.len())
}

fn diff_cache(before: ColdCacheStats, after: ColdCacheStats) -> Result<CacheDelta> {
    let sub = |name: &str, end: u64, start: u64| -> Result<u64> {
        end.checked_sub(start)
            .ok_or_else(|| format!("cache counter {name} moved backwards: {start} -> {end}").into())
    };
    ensure(
        after.total_failures() == 0,
        format!("unexpected cold read failures: {after:?}"),
    )?;
    Ok(CacheDelta {
        gets: sub("object_gets", after.object_gets, before.object_gets)?,
        fetched_bytes: sub("fetched_bytes", after.fetched_bytes, before.fetched_bytes)?,
        hot_hits: sub("hot_hits", after.hot_hits, before.hot_hits)?,
        total_hits: sub("total_hits", after.total_hits(), before.total_hits())?,
        evictions: sub("evictions", after.evictions, before.evictions)?,
        evicted_bytes: sub("evicted_bytes", after.evicted_bytes, before.evicted_bytes)?,
        bypasses: sub(
            "budget_bypasses",
            after.budget_bypasses,
            before.budget_bypasses,
        )?,
        bypassed_bytes: sub(
            "bypassed_bytes",
            after.bypassed_bytes,
            before.bypassed_bytes,
        )?,
        after,
    })
}

fn read_and_check(
    stage: &str,
    tier: &Tier,
    reader: &mut L1WindowReader<'_, DirectoryObjects>,
    spec: &WindowSpec<'_>,
    expect: RoundExpectation,
) -> Result<(CacheDelta, usize)> {
    let before = tier.cache_stats().ok_or("missing cache stats")?;
    let outcome = reader.query_window(spec.window)?;
    let after = tier.cache_stats().ok_or("missing cache stats")?;
    let delta = diff_cache(before, after)?;
    let reconciled = verify_samples(stage, &outcome.samples, &spec.committed, &spec.points)?;

    ensure(
        outcome.local_parts == 0
            && outcome.archived_parts == spec.archived_parts
            && outcome.backfill_bytes == spec.backfill_bytes,
        format!(
            "{stage}: part counts mismatch local={} archived={} backfill_bytes={}",
            outcome.local_parts, outcome.archived_parts, outcome.backfill_bytes
        ),
    )?;
    ensure(
        delta.gets == expect.gets
            && delta.fetched_bytes == expect.fetched_bytes
            && delta.hot_hits == expect.hits
            && delta.total_hits == expect.hits
            && delta.evictions == expect.evictions
            && delta.evicted_bytes == expect.evicted_bytes
            && delta.bypasses == expect.bypasses
            && delta.bypassed_bytes == expect.bypassed_bytes
            && delta.after.resident_parts == expect.resident_parts
            && delta.after.resident_bytes == expect.resident_bytes
            && tier.cached_bytes() == expect.resident_bytes
            && delta.after.waiting_for_fill == 0,
        format!("{stage}: unexpected cache delta {delta:?}"),
    )?;
    Ok((delta, reconciled))
}

fn build_window_spec<'a>(
    pool: &Pool,
    label: &'a str,
    watermark: ReadWatermark,
    points: Vec<(i64, f64)>,
    archived_parts: usize,
    backfill_bytes: usize,
) -> Result<WindowSpec<'a>> {
    let first = points.first().ok_or("empty window points")?.0;
    let last = points.last().ok_or("empty window points")?.0;
    let range = TimeRange::inclusive(first, last)?;
    let committed = pool
        .lock()
        .query_scope_window_with_quota(TABLET, SCOPE, watermark, range, 1)?;
    verify_samples(label, &committed, &committed, &points)?;
    Ok(WindowSpec {
        label,
        window: L1Window {
            tablet_id: TABLET,
            scope_id: SCOPE,
            range,
            watermark,
        },
        committed,
        points,
        archived_parts,
        backfill_bytes,
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Default,
    Resize,
    Scan,
}

fn parse_mode() -> Result<Mode> {
    let mut args = std::env::args_os().skip(1);
    let mode = match args.next() {
        None => Mode::Default,
        Some(arg) => match arg.to_str() {
            Some("--resize") => Mode::Resize,
            Some("--scan") => Mode::Scan,
            _ => return Err("usage: archive_cache [--resize | --scan]".into()),
        },
    };
    if args.next().is_some() {
        return Err("usage: archive_cache [--resize | --scan]".into());
    }
    Ok(mode)
}

fn main() -> Result<()> {
    let mode = parse_mode()?;
    let store = tempfile::tempdir()?;
    let objects = tempfile::tempdir()?;
    let pool = open_pool(store.path())?;
    let (parts, watermark) = write_and_seal(&pool)?;

    let mut part_bytes = [0usize; 3];
    for (slot, part) in part_bytes.iter_mut().zip(&parts) {
        let len = fs::metadata(store.path().join(l1_part_filename(part.part_id)))?.len();
        *slot = usize::try_from(len)?;
    }
    let [b0, b1, b2] = part_bytes;
    let total_archived_bytes = b0 + b1 + b2;
    let window_01_bytes = b0 + b1;
    let window_12_bytes = b1 + b2;
    // Default/`--resize`: any two archived parts fit in cache together; all three exceed capacity.
    // `--scan`: capacity fits only one part at a time so any two parts exceed capacity.
    let single_part_budget = b0.max(b1).max(b2);
    let min_pair_bytes = window_01_bytes.min(window_12_bytes).min(b0 + b2);
    let cache_budget = match mode {
        Mode::Default | Mode::Resize => window_01_bytes.max(window_12_bytes).max(b0 + b2),
        Mode::Scan => single_part_budget,
    };
    ensure(
        b0 > 0
            && b1 > 0
            && b2 > 0
            && cache_budget < total_archived_bytes
            && (mode != Mode::Scan || single_part_budget < min_pair_bytes),
        format!(
            "unexpected part byte sizes: {part_bytes:?} budget={cache_budget} min_pair={min_pair_bytes}"
        ),
    )?;
    println!(
        "sealed blocks={} metric={METRIC} part_bytes={part_bytes:?} total_bytes={total_archived_bytes} cache_budget={cache_budget}",
        parts.len()
    );

    // Stage 1: archive all three sealed parts and verify via DirectoryObjects readbacks.
    let cached_tier = open_tier(objects.path(), cache_budget)?;
    let receipts = archive_all(&pool, &cached_tier, &parts)?;
    for (idx, (receipt, &expected_bytes)) in receipts.iter().zip(&part_bytes).enumerate() {
        ensure(
            receipt.bytes() == expected_bytes,
            format!(
                "receipt {idx} bytes {} != sealed file bytes {expected_bytes}",
                receipt.bytes()
            ),
        )?;
    }
    let obj_stats = cached_tier.object_stats().ok_or("missing object stats")?;
    let cache_after_archive = cached_tier.cache_stats().ok_or("missing cache stats")?;
    ensure(
        obj_stats.archive_receipts == 3
            && obj_stats.archive_puts.attempts == 3
            && obj_stats.archive_puts.successes == 3
            && obj_stats.archive_puts.io_failures == 0
            && obj_stats.archive_puts.verify_failures == 0
            && obj_stats.acknowledged_put_bytes == total_archived_bytes as u64
            && obj_stats.archive_gets.attempts == 3
            && obj_stats.archive_gets.successes == 3
            && obj_stats.archive_gets.io_failures == 0
            && obj_stats.archive_gets.verify_failures == 0
            && obj_stats.archive_verified_bytes == total_archived_bytes as u64
            && cache_after_archive.object_gets == 0
            && cache_after_archive.fetched_bytes == 0
            && cache_after_archive.resident_parts == 0
            && cache_after_archive.resident_bytes == 0,
        format!(
            "unexpected post-archive stats: object={obj_stats:?} cache={cache_after_archive:?}"
        ),
    )?;
    println!(
        "archive_verify parts={} puts={} verify_gets={} verified_bytes={} read_cache_gets={} read_cache_bytes={}",
        obj_stats.archive_receipts,
        obj_stats.archive_puts.attempts,
        obj_stats.archive_gets.attempts,
        obj_stats.archive_verified_bytes,
        cache_after_archive.object_gets,
        cache_after_archive.fetched_bytes
    );

    let grant = L1Window {
        tablet_id: TABLET,
        scope_id: SCOPE,
        range: TimeRange::inclusive(BLOCKS[0][0].0, BLOCKS[2][1].0)?,
        watermark,
    };

    // Private read projection omits archived files while the canonical store stays intact.
    let local = tempfile::tempdir()?;
    if mode == Mode::Scan {
        drop(cached_tier);
        return scan::run(scan::ScanContext {
            pool: &pool,
            store: store.path(),
            objects: objects.path(),
            local: local.path(),
            parts: &parts,
            receipts: &receipts,
            part_bytes,
            single_part_budget,
            min_pair_bytes,
            grant,
            archive_obj_stats: obj_stats,
        });
    }

    let mut history_points = Vec::with_capacity(4);
    history_points.extend_from_slice(&BLOCKS[0]);
    history_points.extend_from_slice(&BLOCKS[1]);
    let history = build_window_spec(
        &pool,
        "blocks_0_1",
        watermark,
        history_points,
        2,
        window_01_bytes,
    )?;

    let mut cached_reader = open_reader(
        local.path(),
        store.path(),
        &cached_tier,
        &parts,
        &receipts,
        grant,
    )?;
    ensure(
        cached_tier.cache_stats() == Some(cache_after_archive),
        "allow_archive unexpectedly modified cache stats",
    )?;

    if mode == Mode::Resize {
        return resize::run(
            &cached_tier,
            &mut cached_reader,
            &history,
            cache_budget,
            window_01_bytes,
            obj_stats,
        );
    }

    let overflow = build_window_spec(&pool, "block_2", watermark, BLOCKS[2].to_vec(), 1, b2)?;

    // Stage 2: first (cold) read of the 2-block historical window.
    let (cold, cold_rows) = read_and_check(
        "cold_read",
        &cached_tier,
        &mut cached_reader,
        &history,
        RoundExpectation {
            gets: 2,
            fetched_bytes: window_01_bytes as u64,
            hits: 0,
            evictions: 0,
            evicted_bytes: 0,
            bypasses: 0,
            bypassed_bytes: 0,
            resident_parts: 2,
            resident_bytes: window_01_bytes,
        },
    )?;
    println!(
        "cold_read window={} parts=0_local+{}_archived gets={} fetched_bytes={} hits={} evictions={} cache_resident={}_parts/{}_bytes reconciled_samples={cold_rows}/{}",
        history.label,
        history.archived_parts,
        cold.gets,
        cold.fetched_bytes,
        cold.total_hits,
        cold.evictions,
        cold.after.resident_parts,
        cold.after.resident_bytes,
        history.points.len()
    );

    // Stage 3: repeated read of the same 2-block historical window hits cache with zero GETs.
    let (warm, warm_rows) = read_and_check(
        "warm_hit",
        &cached_tier,
        &mut cached_reader,
        &history,
        RoundExpectation {
            gets: 0,
            fetched_bytes: 0,
            hits: 2,
            evictions: 0,
            evicted_bytes: 0,
            bypasses: 0,
            bypassed_bytes: 0,
            resident_parts: 2,
            resident_bytes: window_01_bytes,
        },
    )?;
    println!(
        "warm_hit window={} parts=0_local+{}_archived gets={} fetched_bytes={} hits={} evictions={} cache_resident={}_parts/{}_bytes reconciled_samples={warm_rows}/{}",
        history.label,
        history.archived_parts,
        warm.gets,
        warm.fetched_bytes,
        warm.total_hits,
        warm.evictions,
        warm.after.resident_parts,
        warm.after.resident_bytes,
        history.points.len()
    );

    // Stage 4a: read the third block, exceeding cache capacity and evicting block 0 (LRU).
    let (spill, spill_rows) = read_and_check(
        "exceed_capacity",
        &cached_tier,
        &mut cached_reader,
        &overflow,
        RoundExpectation {
            gets: 1,
            fetched_bytes: b2 as u64,
            hits: 0,
            evictions: 1,
            evicted_bytes: b0 as u64,
            bypasses: 0,
            bypassed_bytes: 0,
            resident_parts: 2,
            resident_bytes: window_12_bytes,
        },
    )?;
    println!(
        "exceed_capacity window={} parts=0_local+{}_archived gets={} fetched_bytes={} hits={} evictions={} evicted_bytes={} cache_resident={}_parts/{}_bytes reconciled_samples={spill_rows}/{}",
        overflow.label,
        overflow.archived_parts,
        spill.gets,
        spill.fetched_bytes,
        spill.total_hits,
        spill.evictions,
        spill.evicted_bytes,
        spill.after.resident_parts,
        spill.after.resident_bytes,
        overflow.points.len()
    );

    // Stage 4b: reread the 2-block historical window after capacity eviction.
    // Opening block 0 evicts block 1 (LRU), so block 1 also misses and evicts block 2.
    let (reread, reread_rows) = read_and_check(
        "reread_after_eviction",
        &cached_tier,
        &mut cached_reader,
        &history,
        RoundExpectation {
            gets: 2,
            fetched_bytes: window_01_bytes as u64,
            hits: 0,
            evictions: 2,
            evicted_bytes: window_12_bytes as u64,
            bypasses: 0,
            bypassed_bytes: 0,
            resident_parts: 2,
            resident_bytes: window_01_bytes,
        },
    )?;
    println!(
        "reread_after_eviction window={} parts=0_local+{}_archived gets={} fetched_bytes={} hits={} evictions={} evicted_bytes={} cache_resident={}_parts/{}_bytes reconciled_samples={reread_rows}/{}",
        history.label,
        history.archived_parts,
        reread.gets,
        reread.fetched_bytes,
        reread.total_hits,
        reread.evictions,
        reread.evicted_bytes,
        reread.after.resident_parts,
        reread.after.resident_bytes,
        history.points.len()
    );

    let cached_final = cached_tier
        .cache_stats()
        .ok_or("missing final cache stats")?;
    let obj_after_reads = cached_tier
        .object_stats()
        .ok_or("missing final object stats")?;
    ensure(
        obj_after_reads == obj_stats,
        format!("cold reads mutated archive object stats: {obj_stats:?} -> {obj_after_reads:?}"),
    )?;

    // Stage 5: zero-cache control running the exact same 4-query sequence.
    let zero_tier = open_tier(objects.path(), 0)?;
    let mut zero_reader = open_reader(
        local.path(),
        store.path(),
        &zero_tier,
        &parts,
        &receipts,
        grant,
    )?;
    let control_plan = [
        ("zero_cold", &history),
        ("zero_repeat", &history),
        ("zero_overflow", &overflow),
        ("zero_reread", &history),
    ];
    let mut zero_steps = Vec::with_capacity(control_plan.len());
    let mut zero_reconciled = 0usize;
    let mut zero_expected_rows = 0usize;
    for (step_name, spec) in control_plan {
        let (delta, rows) = read_and_check(
            step_name,
            &zero_tier,
            &mut zero_reader,
            spec,
            RoundExpectation {
                gets: spec.archived_parts as u64,
                fetched_bytes: spec.backfill_bytes as u64,
                hits: 0,
                evictions: 0,
                evicted_bytes: 0,
                bypasses: spec.archived_parts as u64,
                bypassed_bytes: spec.backfill_bytes as u64,
                resident_parts: 0,
                resident_bytes: 0,
            },
        )?;
        zero_reconciled += rows;
        zero_expected_rows += spec.points.len();
        zero_steps.push(format!(
            "{}:{}_gets/{}_bytes",
            spec.label, delta.gets, delta.fetched_bytes
        ));
    }
    let zero_final = zero_tier
        .cache_stats()
        .ok_or("missing zero-cache final stats")?;
    let zero_obj = zero_tier
        .object_stats()
        .ok_or("missing zero-cache object stats")?;
    let expected_zero_bytes = (3 * window_01_bytes + b2) as u64;
    ensure(
        zero_final.budget_bytes == 0
            && zero_final.object_gets == 7
            && zero_final.fetched_bytes == expected_zero_bytes
            && zero_final.total_hits() == 0
            && zero_final.budget_bypasses == 7
            && zero_final.bypassed_bytes == expected_zero_bytes
            && zero_final.resident_parts == 0
            && zero_final.resident_bytes == 0
            && zero_obj.archive_puts.attempts == 0
            && zero_obj.archive_gets.attempts == 0
            && zero_obj.recovery_gets.attempts == 0,
        format!("unexpected zero-cache control stats: cache={zero_final:?} object={zero_obj:?}"),
    )?;
    println!(
        "zero_cache_control budget={} sequence=[{}] total_gets={} total_fetched_bytes={} hits={} bypasses={} reconciled_samples={zero_reconciled}/{zero_expected_rows}",
        zero_final.budget_bytes,
        zero_steps.join(", "),
        zero_final.object_gets,
        zero_final.fetched_bytes,
        zero_final.total_hits(),
        zero_final.budget_bypasses
    );

    let saved_gets = zero_final
        .object_gets
        .checked_sub(cached_final.object_gets)
        .ok_or("cached tier issued more GETs than zero-cache control")?;
    let saved_bytes = zero_final
        .fetched_bytes
        .checked_sub(cached_final.fetched_bytes)
        .ok_or("cached tier fetched more bytes than zero-cache control")?;
    ensure(
        cached_final.object_gets == 5
            && cached_final.fetched_bytes == (2 * window_01_bytes + b2) as u64
            && saved_gets == 2
            && saved_bytes == window_01_bytes as u64,
        format!(
            "unexpected cache savings: cached={cached_final:?} zero={zero_final:?} saved_gets={saved_gets} saved_bytes={saved_bytes}"
        ),
    )?;
    println!(
        "summary cached_read_gets={} cached_fetched_bytes={} zero_cache_gets={} zero_cache_fetched_bytes={} saved_gets={saved_gets} saved_bytes={saved_bytes} archive_verify_gets={} archive_verify_bytes={}",
        cached_final.object_gets,
        cached_final.fetched_bytes,
        zero_final.object_gets,
        zero_final.fetched_bytes,
        obj_stats.archive_gets.attempts,
        obj_stats.archive_verified_bytes
    );
    println!(
        "note scope=local DirectoryObjects GET counts and verified client body bytes only (not remote object-store latency, bandwidth, or billing)."
    );
    println!(
        "note memory=cache eviction drops ColdTier cache residency only; any caller holding a live L1PartReader keeps its Arc body pinned until dropped (L1WindowReader drops each part reader after merging it)."
    );
    Ok(())
}
