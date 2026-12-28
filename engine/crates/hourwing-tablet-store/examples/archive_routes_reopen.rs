// SPDX-License-Identifier: Apache-2.0
//! From engine/:
//!   cargo run --offline --locked -p hourwing-tablet-store --example archive_routes_reopen
//!   cargo run --offline --locked -p hourwing-tablet-store --example archive_routes_reopen -- --progress
//!   cargo run --offline --locked -p hourwing-tablet-store --example archive_routes_reopen -- --resume
//!   cargo run --offline --locked -p hourwing-tablet-store --example archive_routes_reopen -- --resume-limited <ROWS> <BYTES> [--max-gets <N>] [--routes <T:S[,T:S...]>]
//! Local multi-tablet, per-route retention archiving and paged reopen recovery in one persistent
//! pool using `RealFs`, `DirectoryObjects`, and private temporary directories. No network.
//!
//! Stages:
//! 1. Seal independent L1 parts across two tablets and three routes with different retention ages
//!    so the same `NOW_MS` exercises both expired and non-expired controls on every route, then
//!    drive `ArchiveRoutes::run_background_with_route_retention` until clean and drain on stop.
//!    Seal one late expired part on Route C after stop closes admission, leaving it unarchived.
//! 2. Shut down and reopen the same on-disk pool and object directory with a fresh incremental
//!    driver (no pre-populated part list), walk each route via `ArchiveRoutes::recheck_page`, and
//!    require confirmed `ArchiveOutcome::Archived` receipts before counting any part as recovered.
//! 3. Run an ordinary rescan via `run_background_with_route_retention` and verify zero re-uploads
//!    for all recovered parts while only the previously unconfirmed part is uploaded.
//! 4. Run a steady-state ordinary rescan confirming zero PUT, zero GET, and zero bytes, while all
//!    local L1 originals remain intact on disk.
//!
//! `--progress` mode reuses the same real pool, `DirectoryObjects`, per-route retention, and paged
//! recovery path while subscribing `ArchiveProgress` to `run_background_with_route_retention` and
//! printing per-`(tablet, scope)` progress across stop-drain, clean scan, reopen paged recovery,
//! post-recovery catch-up, and steady-state rescan. It explicitly separates current-process
//! cumulative `ArchiveProgress` counters, recovered receipts, unconfirmed parts, and
//! `last_scan_clean()` (stop-drain to zero in-flight does not equal scan completion, and counter
//! reset after reopen is not data loss).
//!
//! `--resume` mode reuses the same two-tablet, three-route on-disk pool, `DirectoryObjects`,
//! out-of-order per-route retention policy, and fixed `NOW_MS`, driving reopened recovery through
//! `ArchiveRoutes::start_recovery_with_route_retention` chained with `RecoveryWalk::with_budget`
//! without manually computing cutoffs or stitching cursors. It verifies bounded non-progress exit
//! when exhausted without replenishment, exercises cross-round row and byte budget exhaustion with
//! explicit `add_budget` replenishment resuming from saved positions without repeat GETs, checks
//! per-route cutoffs, distinguishes catalog walk completion from clean recovery, and hands back to
//! `run_background_with_route_retention` to confirm 0 re-uploads, 1 catch-up upload, steady-state
//! zero I/O, and all 9 local L1 originals intact on disk.
//!
//! `--resume-limited <ROWS> <BYTES> [--max-gets <N>] [--routes <T:S[,T:S...]>]` reuses the same
//! two-tablet, three-route on-disk pool, `DirectoryObjects`, per-route retention policy, `NOW_MS`,
//! `RecoveryWalk::with_budget` (or `RecoveryWalk::with_budget_and_get_limit` when `--max-gets <N>`
//! is supplied), and `BudgetedRecoveryWalk::progress` snapshots under caller-supplied total catalog
//! row (`0..=1024`), GET encoded byte (`0..=16_777_216`), and optional recovery-stage GET slot
//! (`0..=1024`) caps without automatic budget replenishment. When `--routes <T:S[,T:S...]>` is
//! supplied, it uses `ArchiveRoutes::start_recovery_subset_with_route_retention` with the full
//! per-route retention policy to recover only the selected `(tablet, scope)` routes in registration
//! order; selection mode never enters ordinary full rescan, uploads, or deletes even when all
//! selected routes finish, and reports recovery-stage actual GETs, budget charges, stop reasons,
//! and only selected-route progress separately. Invalid, missing, empty, duplicate, unregistered,
//! or oversized arguments are rejected before creating temporary directories, opening storage, or
//! printing output. Without `--routes`, all existing modes behave unchanged: `--max-gets`
//! constrains the recovery stage only, incomplete walks exit boundedly without entering ordinary
//! rescan or uploading, and recovery cursors are explicitly process-local only.
//!
//! Boundaries:
//! - Local filesystem and `DirectoryObjects` only; no cloud object store, network, polling
//!   service, sleep-based progress guessing, crash/power-loss durability, or local original
//!   reclamation claims.

#![forbid(unsafe_code)]
#![deny(clippy::unwrap_used)]

#[path = "archive_routes_reopen/limited.rs"]
mod limited;
#[path = "archive_routes_reopen/progress.rs"]
mod progress;
#[path = "archive_routes_reopen/resume.rs"]
mod resume;

use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::{
    CanonicalLabel, ContractError, CoverageManifest, Epoch, NodeWriteBatch, OriginSeq, SampleValue,
    ScopeGroupId, ScopeId, SimClock, SingleScopePartMeta, SlotId, SlotRange, SubBatchId, TabletId,
    TabletRegistration, TabletRole, TabletStorageEngine, TabletWriteSubBatch,
};
use hourwing_tablet_store::{
    l1_part::cold::{
        ArchiveBudget, ArchiveEvent, ArchiveOutcome, ArchiveProgress, ArchiveRoutes, ArchiveStop,
        ArchivedPart, ColdObjectRequests, ColdObjectStats, ColdTier, DirectoryObjects,
    },
    l1_part_filename, OnlineMaintenance, PersistentTabletPool, TabletPoolConfig,
};
use parking_lot::Mutex;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Display,
    fs,
    path::Path,
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
type Pool = Mutex<PersistentTabletPool<RealFs, SimClock>>;
type Tier = ColdTier<DirectoryObjects>;
type Routes<'a> = ArchiveRoutes<'a, DirectoryObjects, SimClock, Pool, true>;
type RouteKey = (TabletId, ScopeId);
type ReceiptKey = (TabletId, ScopeId, i64);
type ReceiptMap = BTreeMap<ReceiptKey, (String, usize)>;
type RouteBytes = BTreeMap<RouteKey, u64>;

const TABLET_1: TabletId = TabletId(1);
const TABLET_2: TabletId = TabletId(2);
const SCOPE_A: ScopeId = ScopeId(7);
const SCOPE_C: ScopeId = ScopeId(8);
const EPOCH: Epoch = Epoch(1);

const ROUTE_A: RouteKey = (TABLET_1, SCOPE_A);
const ROUTE_B: RouteKey = (TABLET_2, SCOPE_A);
const ROUTE_C: RouteKey = (TABLET_1, SCOPE_C);
const AUTHORIZED: [RouteKey; 3] = [ROUTE_A, ROUTE_B, ROUTE_C];

const DAY_MS: i64 = 86_400_000;
const NOW_MS: i64 = 40 * DAY_MS;
const RETENTION_SHORT_MS: u64 = 10 * 86_400_000;
const RETENTION_LONG_MS: u64 = 20 * 86_400_000;
// Supply per-route retentions out of registration order to verify key-based binding.
const ROUTE_RETENTIONS: [(RouteKey, u64); 3] = [
    (ROUTE_C, RETENTION_LONG_MS),
    (ROUTE_A, RETENTION_SHORT_MS),
    (ROUTE_B, RETENTION_LONG_MS),
];

const MAX_PART_BYTES: usize = 1 << 20;
const WORK_BUDGET: ArchiveBudget = ArchiveBudget {
    parts: 2,
    bytes: MAX_PART_BYTES,
};
const ROUTE_SHARE: ArchiveBudget = ArchiveBudget {
    parts: 8,
    bytes: 64 * 1024,
};
const TOTAL_RECORDS: ArchiveBudget = ArchiveBudget {
    parts: ROUTE_SHARE.parts * AUTHORIZED.len(),
    bytes: ROUTE_SHARE.bytes * AUTHORIZED.len(),
};
const SHARES: [ArchiveBudget; 3] = [ROUTE_SHARE; 3];
const RECOVERY_PAGE: ArchiveBudget = ArchiveBudget {
    parts: 2,
    bytes: MAX_PART_BYTES,
};
const TURN_INTERVAL: Duration = Duration::from_millis(2);
const TIMEOUT: Duration = Duration::from_secs(10);
const EXPECTED_STAGE1_ARCHIVED: usize = 5;

#[derive(Clone, Copy)]
struct RouteSpec {
    name: &'static str,
    route: RouteKey,
    slot: SlotId,
    metric: &'static str,
    retention_ms: u64,
    expected_pages: usize,
    expected_examined: usize,
    expected_stage1_archived: usize,
    expected_recovered: usize,
    expected_unconfirmed: usize,
}

const ROUTE_SPECS: [RouteSpec; 3] = [
    RouteSpec {
        name: "t1_s7_10d",
        route: ROUTE_A,
        slot: SlotId(1),
        metric: "archive_route_a_short",
        retention_ms: RETENTION_SHORT_MS,
        expected_pages: 3,
        expected_examined: 6,
        expected_stage1_archived: 2,
        expected_recovered: 2,
        expected_unconfirmed: 0,
    },
    RouteSpec {
        name: "t2_s7_20d",
        route: ROUTE_B,
        slot: SlotId(65),
        metric: "archive_route_b_long",
        retention_ms: RETENTION_LONG_MS,
        expected_pages: 2,
        expected_examined: 3,
        expected_stage1_archived: 2,
        expected_recovered: 2,
        expected_unconfirmed: 0,
    },
    RouteSpec {
        name: "t1_s8_20d",
        route: ROUTE_C,
        slot: SlotId(2),
        metric: "archive_route_c_long",
        retention_ms: RETENTION_LONG_MS,
        expected_pages: 3,
        expected_examined: 6,
        expected_stage1_archived: 1,
        expected_recovered: 1,
        expected_unconfirmed: 1,
    },
];

// Space every route's blocks by at least 8 days (> 7-day Small-tier t_max_ms) so
// OnlineMaintenance seals each batch into an independent L1 part without merging.
// At NOW_MS = 40d:
// - ROUTE_A (10d retention, cutoff 30d): 10d and 20d expire; 30d is the exact-cutoff hot control.
// - ROUTE_B (20d retention, cutoff 20d): 2d and 12d expire; 20d is the exact-cutoff hot control.
// - ROUTE_C (20d retention, cutoff 20d): 10d expires; 20d stays hot on the same tablet as A's 20d.
const INITIAL_PARTS: [(RouteKey, i64, f64); 8] = [
    (ROUTE_A, 10 * DAY_MS, 10.1),
    (ROUTE_C, 10 * DAY_MS, 10.3),
    (ROUTE_B, 2 * DAY_MS, 2.2),
    (ROUTE_A, 20 * DAY_MS, 20.1),
    (ROUTE_C, 20 * DAY_MS, 20.3),
    (ROUTE_B, 12 * DAY_MS, 12.2),
    (ROUTE_A, 30 * DAY_MS, 30.1),
    (ROUTE_B, 20 * DAY_MS, 20.2),
];

// Sealed after Stage 1 stops and drains, before shutdown: expired for ROUTE_C (1d < 20d)
// and present on disk, but absent from DirectoryObjects so recovery must leave it unconfirmed.
const LATE_UNARCHIVED_PART: (RouteKey, i64, f64) = (ROUTE_C, DAY_MS, 1.3);

struct DriveOutcome {
    archived: Vec<(SingleScopePartMeta, ArchivedPart)>,
    progress: ArchiveProgress,
}

struct RouteRecovery {
    pages: usize,
    examined: usize,
    charged_bytes: usize,
    recovered: Vec<(SingleScopePartMeta, ArchivedPart)>,
    failed: Vec<(u64, ContractError)>,
    stale: Vec<u64>,
}

impl RouteRecovery {
    fn unconfirmed(&self) -> usize {
        self.failed.len() + self.stale.len()
    }

    fn verified_bytes(&self) -> u64 {
        self.recovered
            .iter()
            .map(|(_, receipt)| receipt.bytes() as u64)
            .sum()
    }
}

fn ensure(cond: bool, msg: impl Display) -> Result<()> {
    if cond {
        Ok(())
    } else {
        Err(msg.to_string().into())
    }
}

fn route_spec(route: RouteKey) -> Result<RouteSpec> {
    ROUTE_SPECS
        .iter()
        .copied()
        .find(|spec| spec.route == route)
        .ok_or_else(|| format!("unknown route ({}, {})", route.0 .0, route.1 .0).into())
}

fn through_ms(now_ms: i64, retention_ms: u64) -> Result<i64> {
    now_ms
        .checked_sub_unsigned(retention_ms)
        .and_then(|cutoff| cutoff.checked_sub(1))
        .ok_or_else(|| {
            format!("retention cutoff underflow: now={now_ms} age={retention_ms}").into()
        })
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

fn open_tier(objects: &Path) -> Result<Tier> {
    Ok(ColdTier::start(DirectoryObjects::open(objects)?, MAX_PART_BYTES, 0)?.with_object_stats())
}

fn open_routes<'a>(pool: &'a Pool, tier: &'a Tier) -> Result<Routes<'a>> {
    Ok(ArchiveRoutes::new_incremental(
        tier,
        pool,
        &AUTHORIZED,
        WORK_BUDGET,
        TOTAL_RECORDS,
        &SHARES,
    )?)
}

fn register_tablets(pool: &Pool) -> Result<()> {
    let group = ScopeGroupId::SHARED;
    let mut db = pool.lock();
    for (tablet, start, end) in [(TABLET_1, 0, 63), (TABLET_2, 64, 127)] {
        let slots = SlotRange::new(start, end)?;
        db.register_tablet(TabletRegistration::standard(
            group,
            tablet,
            slots,
            EPOCH,
            TabletRole::Primary,
            CoverageManifest::new_full(group, tablet, slots, EPOCH),
        ))?;
    }
    Ok(())
}

fn seal_one(
    pool: &Pool,
    maintenance: &mut OnlineMaintenance,
    spec: RouteSpec,
    ts_ms: i64,
    value: f64,
) -> Result<u64> {
    let (tablet, scope) = spec.route;
    let group = ScopeGroupId::SHARED;
    let seq = {
        let mut db = pool.lock();
        let (def, is_new) = db.allocate_series(
            tablet,
            scope,
            spec.slot,
            vec![CanonicalLabel::new("__name__", spec.metric)?],
            OriginSeq::ZERO,
        )?;
        let series_id = def.series_id;
        let payload_sha256: [u8; 32] = Sha256::digest(format!(
            "t={} s={} metric={} ts={ts_ms} value={value}",
            tablet.0, scope.0, spec.metric
        ))
        .into();
        let mut writes = db.submit_node_write_batch(NodeWriteBatch {
            sub_batches: vec![TabletWriteSubBatch {
                tablet_id: tablet,
                epoch: EPOCH,
                scope_id: scope,
                sub_batch_id: SubBatchId::derive(&payload_sha256, group, tablet),
                payload_sha256,
                samples: vec![(series_id, ts_ms, SampleValue::Float(value))],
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
        db.advance_committed_seq(tablet, EPOCH, seq)?;
        seq.0
    };

    let checkpoint = maintenance.step_at_wall_ms(pool, NOW_MS)?;
    ensure(
        checkpoint.checkpoint_rows == 1 && checkpoint.l0_splits == 0 && checkpoint.l1_merges == 0,
        format!(
            "unexpected checkpoint for {}: rows={} splits={} merges={}",
            spec.name, checkpoint.checkpoint_rows, checkpoint.l0_splits, checkpoint.l1_merges
        ),
    )?;
    let split = maintenance.step_at_wall_ms(pool, NOW_MS)?;
    ensure(
        split.checkpoint_rows == 0 && split.l0_splits == 1 && split.l1_merges == 0,
        format!(
            "unexpected L0 split for {}: rows={} splits={} merges={}",
            spec.name, split.checkpoint_rows, split.l0_splits, split.l1_merges
        ),
    )?;
    Ok(seq)
}

fn on_worker<T: Send>(job: impl FnOnce() -> T + Send) -> Result<T> {
    thread::scope(|scope| {
        scope
            .spawn(job)
            .join()
            .map_err(|_| Box::<dyn std::error::Error>::from("archive thread panicked"))
    })
}

fn drive_until_clean(driver: &mut Routes<'_>) -> Result<DriveOutcome> {
    let stop = ArchiveStop::default();
    let progress = ArchiveProgress::new(&AUTHORIZED);
    let deadline = Instant::now() + TIMEOUT;
    let mut timed_out = false;
    let mut callback_error: Option<String> = None;
    let mut archived = Vec::new();
    let run_result = on_worker(|| {
        driver.run_background_with_route_retention(
            || {
                if Instant::now() > deadline {
                    timed_out = true;
                    stop.request_stop();
                }
                NOW_MS
            },
            &ROUTE_RETENTIONS,
            TURN_INTERVAL,
            &stop,
            progress.subscribe(|event| match event {
                ArchiveEvent::Round(turn) => {
                    if turn.deferred != 0 {
                        callback_error.get_or_insert_with(|| {
                            format!(
                                "unexpected deferral on ({}, {}): deferred={}",
                                turn.tablet_id.0, turn.scope_id.0, turn.deferred
                            )
                        });
                        stop.request_stop();
                        return;
                    }
                    match turn.result {
                        Ok(round) => {
                            if round.failed != 0 || round.too_large != 0 {
                                callback_error.get_or_insert_with(|| {
                                    format!(
                                        "unexpected round failure on ({}, {}): {round:?}",
                                        turn.tablet_id.0, turn.scope_id.0
                                    )
                                });
                                stop.request_stop();
                                return;
                            }
                        }
                        Err(err) => {
                            callback_error.get_or_insert_with(|| {
                                format!(
                                    "route error on ({}, {}): {err}",
                                    turn.tablet_id.0, turn.scope_id.0
                                )
                            });
                            stop.request_stop();
                            return;
                        }
                    }
                    let all_clean = AUTHORIZED.iter().all(|&(tablet, scope)| {
                        progress
                            .snapshot(tablet, scope)
                            .is_some_and(|slot| slot.last_scan_clean())
                    });
                    if all_clean {
                        stop.request_stop();
                    }
                }
                ArchiveEvent::Completion(done) => match done.outcome {
                    ArchiveOutcome::Archived(receipt) => archived.push((done.meta, receipt)),
                    other => {
                        callback_error.get_or_insert_with(|| {
                            format!(
                                "unexpected completion for part {}: {other:?}",
                                done.meta.part_id
                            )
                        });
                        stop.request_stop();
                    }
                },
            }),
        )
    })?;
    run_result?;
    ensure(!timed_out, "background archive driver timed out")?;
    if let Some(err) = callback_error {
        return Err(err.into());
    }
    ensure(
        driver.in_flight()? == ArchiveBudget::default(),
        "archive driver still had in-flight jobs after drain",
    )?;
    Ok(DriveOutcome { archived, progress })
}

fn recover_route_paged(driver: &mut Routes<'_>, spec: RouteSpec) -> Result<RouteRecovery> {
    let (tablet, scope) = spec.route;
    let cutoff_inclusive = through_ms(NOW_MS, spec.retention_ms)?;
    let recovery = on_worker(move || -> hourwing_tablet_contract::Result<RouteRecovery> {
        let mut cursor = None;
        let mut pages = 0usize;
        let mut examined = 0usize;
        let mut charged_bytes = 0usize;
        let mut recovered = Vec::new();
        let mut failed = Vec::new();
        let mut stale = Vec::new();
        loop {
            let page = driver.recheck_page(
                tablet,
                scope,
                cutoff_inclusive,
                RECOVERY_PAGE,
                cursor.as_ref(),
            )?;
            pages += 1;
            examined += page.examined;
            charged_bytes += page.charged_bytes;
            for item in page.items {
                match item.outcome {
                    ArchiveOutcome::Archived(receipt) => {
                        recovered.push((item.meta, receipt));
                    }
                    ArchiveOutcome::Failed(err) => {
                        failed.push((item.meta.part_id, err));
                    }
                    ArchiveOutcome::Stale => {
                        stale.push(item.meta.part_id);
                    }
                }
            }
            match page.next? {
                Some(next) => cursor = Some(next),
                None => break,
            }
        }
        Ok(RouteRecovery {
            pages,
            examined,
            charged_bytes,
            recovered,
            failed,
            stale,
        })
    })??;
    Ok(recovery)
}

fn sub_u64(name: &str, after: u64, before: u64) -> Result<u64> {
    after
        .checked_sub(before)
        .ok_or_else(|| format!("object counter {name} moved backwards: {before} -> {after}").into())
}

fn diff_requests(
    prefix: &str,
    before: ColdObjectRequests,
    after: ColdObjectRequests,
) -> Result<ColdObjectRequests> {
    Ok(ColdObjectRequests {
        attempts: sub_u64(
            &format!("{prefix}.attempts"),
            after.attempts,
            before.attempts,
        )?,
        successes: sub_u64(
            &format!("{prefix}.successes"),
            after.successes,
            before.successes,
        )?,
        io_failures: sub_u64(
            &format!("{prefix}.io_failures"),
            after.io_failures,
            before.io_failures,
        )?,
        verify_failures: sub_u64(
            &format!("{prefix}.verify_failures"),
            after.verify_failures,
            before.verify_failures,
        )?,
    })
}

fn diff_object_stats(before: ColdObjectStats, after: ColdObjectStats) -> Result<ColdObjectStats> {
    Ok(ColdObjectStats {
        archive_receipts: sub_u64(
            "archive_receipts",
            after.archive_receipts,
            before.archive_receipts,
        )?,
        recovery_receipts: sub_u64(
            "recovery_receipts",
            after.recovery_receipts,
            before.recovery_receipts,
        )?,
        archive_puts: diff_requests("archive_puts", before.archive_puts, after.archive_puts)?,
        put_request_bytes: sub_u64(
            "put_request_bytes",
            after.put_request_bytes,
            before.put_request_bytes,
        )?,
        acknowledged_put_bytes: sub_u64(
            "acknowledged_put_bytes",
            after.acknowledged_put_bytes,
            before.acknowledged_put_bytes,
        )?,
        archive_gets: diff_requests("archive_gets", before.archive_gets, after.archive_gets)?,
        archive_verified_bytes: sub_u64(
            "archive_verified_bytes",
            after.archive_verified_bytes,
            before.archive_verified_bytes,
        )?,
        recovery_gets: diff_requests("recovery_gets", before.recovery_gets, after.recovery_gets)?,
        recovery_verified_bytes: sub_u64(
            "recovery_verified_bytes",
            after.recovery_verified_bytes,
            before.recovery_verified_bytes,
        )?,
    })
}

fn print_stage_stats(stage: &str, stats: ColdObjectStats) {
    let total_gets = stats.archive_gets.attempts + stats.recovery_gets.attempts;
    let total_verified_bytes = stats.archive_verified_bytes + stats.recovery_verified_bytes;
    println!(
        "stage={stage} puts={} put_ok={} put_bytes={} gets={} (verify_get={} recovery_get={} recovery_io_err={} verify_err={}) verified_bytes={} (archive_bytes={} recovery_bytes={}) archive_receipts={} recovery_receipts={}",
        stats.archive_puts.attempts,
        stats.archive_puts.successes,
        stats.acknowledged_put_bytes,
        total_gets,
        stats.archive_gets.attempts,
        stats.recovery_gets.attempts,
        stats.recovery_gets.io_failures,
        stats.archive_gets.verify_failures + stats.recovery_gets.verify_failures,
        total_verified_bytes,
        stats.archive_verified_bytes,
        stats.recovery_verified_bytes,
        stats.archive_receipts,
        stats.recovery_receipts,
    );
}

fn check_route_progress(
    stage: &str,
    progress: &ArchiveProgress,
    spec: RouteSpec,
    expected_verified: u64,
) -> Result<()> {
    let (tablet, scope) = spec.route;
    let slot = progress
        .snapshot(tablet, scope)
        .ok_or_else(|| format!("{stage}: missing progress snapshot for {}", spec.name))?;
    ensure(
        slot.last_scan_clean()
            && slot.in_flight == ArchiveBudget::default()
            && slot.totals.queued == expected_verified
            && slot.totals.verified == expected_verified
            && slot.totals.stale == 0
            && slot.totals.completion_failures == 0
            && slot.totals.route_failures == 0
            && slot.totals.probe_failures == 0
            && slot.totals.deferred == 0
            && slot.totals.too_large == 0,
        format!("{stage}: unexpected progress for {}: {slot:?}", spec.name),
    )?;
    Ok(())
}

const USAGE: &str = "usage: archive_routes_reopen [--progress | --resume | --resume-limited <ROWS> <BYTES> [--max-gets <N>] [--routes <T:S[,T:S...]>]]";

#[derive(Clone, Debug, PartialEq, Eq)]
enum Mode {
    Default,
    Progress,
    Resume,
    ResumeLimited {
        budget: ArchiveBudget,
        max_gets: Option<usize>,
        routes: Option<Vec<RouteKey>>,
    },
}

fn parse_budget_arg(name: &str, raw: Option<&str>, max: usize) -> Result<usize> {
    let raw = raw.ok_or_else(|| format!("missing {name}; {USAGE}"))?;
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!(
            "invalid {name} '{raw}': expected an unsigned base-10 integer in 0..={max}"
        )
        .into());
    }
    let value = raw.parse::<usize>().map_err(|_| {
        format!("invalid {name} '{raw}': exceeds maximum {max} (expected 0..={max})")
    })?;
    if value > max {
        return Err(format!("{name} {value} exceeds maximum {max} (expected 0..={max})").into());
    }
    Ok(value)
}

fn parse_mode_from<I, S>(args: I) -> Result<Mode>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut args = args.into_iter();
    let mode = match args.next().as_ref().map(AsRef::as_ref) {
        None => Mode::Default,
        Some("--progress") => Mode::Progress,
        Some("--resume") => Mode::Resume,
        Some("--resume-limited") => {
            let rows_arg = args.next();
            let bytes_arg = args.next();
            let rows = parse_budget_arg(
                "ROWS",
                rows_arg.as_ref().map(AsRef::as_ref),
                limited::MAX_LIMITED_ROWS,
            )?;
            let bytes = parse_budget_arg(
                "BYTES",
                bytes_arg.as_ref().map(AsRef::as_ref),
                limited::MAX_LIMITED_BYTES,
            )?;
            let mut max_gets = None;
            let mut routes = None;
            while let Some(flag) = args.next() {
                match flag.as_ref() {
                    "--max-gets" => {
                        if max_gets.is_some() {
                            return Err(format!("duplicate --max-gets; {USAGE}").into());
                        }
                        let gets_arg = args.next();
                        max_gets = Some(parse_budget_arg(
                            "MAX_GETS",
                            gets_arg.as_ref().map(AsRef::as_ref),
                            limited::MAX_LIMITED_GETS,
                        )?);
                    }
                    "--routes" => {
                        if routes.is_some() {
                            return Err(format!("duplicate --routes; {USAGE}").into());
                        }
                        let routes_arg = args.next();
                        routes = Some(limited::parse_routes_arg(
                            routes_arg.as_ref().map(AsRef::as_ref),
                        )?);
                    }
                    _ => return Err(USAGE.into()),
                }
            }
            Mode::ResumeLimited {
                budget: ArchiveBudget { parts: rows, bytes },
                max_gets,
                routes,
            }
        }
        Some(_) => return Err(USAGE.into()),
    };
    if args.next().is_some() {
        return Err(USAGE.into());
    }
    Ok(mode)
}

fn parse_mode() -> Result<Mode> {
    parse_mode_from(std::env::args().skip(1))
}

fn seed_initial_parts(pool: &Pool, maintenance: &mut OnlineMaintenance) -> Result<()> {
    for (route, ts_ms, value) in INITIAL_PARTS {
        let spec = route_spec(route)?;
        seal_one(pool, maintenance, spec, ts_ms, value)?;
    }
    let db = pool.lock();
    ensure(
        db.l0_part_ids(TABLET_1)?.is_empty() && db.l0_part_ids(TABLET_2)?.is_empty(),
        "expected no remaining L0 parts after initial sealing",
    )?;
    ensure(
        db.l1_parts(TABLET_1)?.len() == 5 && db.l1_parts(TABLET_2)?.len() == 3,
        "unexpected initial sealed L1 part counts across tablets",
    )?;
    Ok(())
}

fn seal_late_unarchived(
    pool: &Pool,
    maintenance: &mut OnlineMaintenance,
) -> Result<(RouteSpec, i64, u64)> {
    let (late_route, late_ts, late_value) = LATE_UNARCHIVED_PART;
    let late_spec = route_spec(late_route)?;
    let late_seq = seal_one(pool, maintenance, late_spec, late_ts, late_value)?;
    Ok((late_spec, late_ts, late_seq))
}

fn committed_seqs(pool: &Pool) -> Result<[(TabletId, u64); 2]> {
    let db = pool.lock();
    Ok([
        (TABLET_1, db.tablet_fence_state(TABLET_1)?.committed_seq.0),
        (TABLET_2, db.tablet_fence_state(TABLET_2)?.committed_seq.0),
    ])
}

fn verify_reopened_committed_seqs(pool: &Pool, expected: [(TabletId, u64); 2]) -> Result<()> {
    for (tablet, expected_seq) in expected {
        let actual_seq = pool.lock().tablet_fence_state(tablet)?.committed_seq.0;
        ensure(
            actual_seq == expected_seq,
            format!(
                "tablet {} committed_seq diverged after reopen: {actual_seq} != {expected_seq}",
                tablet.0
            ),
        )?;
    }
    Ok(())
}

fn verify_stage1_receipts(
    archived: Vec<(SingleScopePartMeta, ArchivedPart)>,
    recorded_parts: usize,
) -> Result<(ReceiptMap, RouteBytes, u64)> {
    let mut receipts: ReceiptMap = BTreeMap::new();
    let mut route_bytes: RouteBytes = BTreeMap::new();
    let mut archived_bytes = 0u64;
    for (meta, receipt) in archived {
        let route = (meta.tablet_id, meta.scope_id);
        let spec = route_spec(route)?;
        let max_eligible = through_ms(NOW_MS, spec.retention_ms)?;
        ensure(
            meta.time_window.max_ts <= max_eligible,
            format!(
                "stage 1 archived non-expired part {} on {} (max_ts={} > {max_eligible})",
                meta.part_id, spec.name, meta.time_window.max_ts
            ),
        )?;
        let bytes = receipt.bytes() as u64;
        archived_bytes += bytes;
        *route_bytes.entry(route).or_insert(0) += bytes;
        let key = (meta.tablet_id, meta.scope_id, meta.time_window.max_ts);
        ensure(
            receipts
                .insert(key, (receipt.object_name(), receipt.bytes()))
                .is_none(),
            format!("duplicate stage 1 archive completion for {key:?}"),
        )?;
    }
    ensure(
        receipts.len() == EXPECTED_STAGE1_ARCHIVED && recorded_parts == EXPECTED_STAGE1_ARCHIVED,
        format!(
            "expected {EXPECTED_STAGE1_ARCHIVED} archived parts in stage 1, got receipts={} recorded={recorded_parts}",
            receipts.len(),
        ),
    )?;
    Ok((receipts, route_bytes, archived_bytes))
}

fn verify_stage1_stats(stats: ColdObjectStats, archived_bytes: u64) -> Result<()> {
    let expected = EXPECTED_STAGE1_ARCHIVED as u64;
    ensure(
        stats.archive_puts.attempts == expected
            && stats.archive_puts.successes == expected
            && stats.archive_puts.io_failures == 0
            && stats.archive_puts.verify_failures == 0
            && stats.put_request_bytes == archived_bytes
            && stats.acknowledged_put_bytes == archived_bytes
            && stats.archive_gets.attempts == expected
            && stats.archive_gets.successes == expected
            && stats.archive_gets.io_failures == 0
            && stats.archive_gets.verify_failures == 0
            && stats.archive_verified_bytes == archived_bytes
            && stats.archive_receipts == expected
            && stats.recovery_gets == ColdObjectRequests::default()
            && stats.recovery_receipts == 0
            && stats.recovery_verified_bytes == 0,
        format!("unexpected stage 1 stats: {stats:?}"),
    )?;
    Ok(())
}

fn verify_route_recovery(
    spec: RouteSpec,
    recovery: &RouteRecovery,
    remaining_stage1: &mut ReceiptMap,
    recovered_part_ids: &mut BTreeSet<u64>,
    unconfirmed_part_ids: &mut BTreeSet<u64>,
) -> Result<()> {
    ensure(
        recovery.pages == spec.expected_pages
            && recovery.examined == spec.expected_examined
            && recovery.recovered.len() == spec.expected_recovered
            && recovery.unconfirmed() == spec.expected_unconfirmed
            && recovery.stale.is_empty(),
        format!(
            "unexpected paged recovery for {}: pages={} examined={} recovered={} failed={} stale={}",
            spec.name,
            recovery.pages,
            recovery.examined,
            recovery.recovered.len(),
            recovery.failed.len(),
            recovery.stale.len(),
        ),
    )?;
    let cutoff_inclusive = through_ms(NOW_MS, spec.retention_ms)?;
    for (meta, receipt) in &recovery.recovered {
        ensure(
            (meta.tablet_id, meta.scope_id) == spec.route
                && meta.time_window.max_ts <= cutoff_inclusive,
            format!(
                "recovered part {} outside route/cutoff on {}",
                meta.part_id, spec.name
            ),
        )?;
        let key = (meta.tablet_id, meta.scope_id, meta.time_window.max_ts);
        let (expected_name, expected_bytes) = remaining_stage1
            .remove(&key)
            .ok_or_else(|| format!("unexpected recovered receipt for {key:?}"))?;
        ensure(
            receipt.object_name() == expected_name && receipt.bytes() == expected_bytes,
            format!(
                "recovered receipt mismatch for {key:?}: got ({}, {}) expected ({expected_name}, {expected_bytes})",
                receipt.object_name(),
                receipt.bytes(),
            ),
        )?;
        ensure(
            recovered_part_ids.insert(meta.part_id),
            format!("duplicate recovered part_id {}", meta.part_id),
        )?;
    }
    for (part_id, err) in &recovery.failed {
        ensure(
            matches!(err, ContractError::StorageIo(_)),
            format!("expected StorageIo for unconfirmed part {part_id}, got {err:?}"),
        )?;
        ensure(
            !recovered_part_ids.contains(part_id) && unconfirmed_part_ids.insert(*part_id),
            format!("unconfirmed part {part_id} overlapped recovered or duplicate set"),
        )?;
    }
    Ok(())
}

fn verify_stage2_recovery(
    remaining_stage1: &ReceiptMap,
    recovered_part_ids: &BTreeSet<u64>,
    unconfirmed_part_ids: &BTreeSet<u64>,
    recorded_parts: usize,
    recover_delta: ColdObjectStats,
    stage1_bytes: u64,
) -> Result<()> {
    ensure(
        remaining_stage1.is_empty()
            && recovered_part_ids.len() == EXPECTED_STAGE1_ARCHIVED
            && unconfirmed_part_ids.len() == 1
            && recorded_parts == recovered_part_ids.len(),
        format!(
            "recovery accounting mismatch: remaining={} recovered={} unconfirmed={} recorded={recorded_parts}",
            remaining_stage1.len(),
            recovered_part_ids.len(),
            unconfirmed_part_ids.len(),
        ),
    )?;
    ensure(
        recover_delta.archive_puts == ColdObjectRequests::default()
            && recover_delta.put_request_bytes == 0
            && recover_delta.acknowledged_put_bytes == 0
            && recover_delta.archive_gets == ColdObjectRequests::default()
            && recover_delta.archive_verified_bytes == 0
            && recover_delta.archive_receipts == 0
            && recover_delta.recovery_gets.attempts == 6
            && recover_delta.recovery_gets.successes == 5
            && recover_delta.recovery_gets.io_failures == 1
            && recover_delta.recovery_gets.verify_failures == 0
            && recover_delta.recovery_receipts == 5
            && recover_delta.recovery_verified_bytes == stage1_bytes,
        format!("unexpected stage 2 recovery stats: {recover_delta:?}"),
    )?;
    Ok(())
}

fn verify_stage3_rescan(
    archived: &[(SingleScopePartMeta, ArchivedPart)],
    recovered_part_ids: &BTreeSet<u64>,
    unconfirmed_part_ids: &BTreeSet<u64>,
    recorded_parts: usize,
    rescan_delta: ColdObjectStats,
) -> Result<(u64, u64)> {
    ensure(
        archived.len() == 1,
        format!(
            "expected only the 1 unconfirmed part to upload in stage 3, got {}",
            archived.len()
        ),
    )?;
    let (late_meta, late_receipt) = &archived[0];
    let late_bytes = late_receipt.bytes() as u64;
    ensure(
        !recovered_part_ids.contains(&late_meta.part_id)
            && unconfirmed_part_ids.contains(&late_meta.part_id)
            && (late_meta.tablet_id, late_meta.scope_id) == LATE_UNARCHIVED_PART.0
            && late_meta.time_window.max_ts == LATE_UNARCHIVED_PART.1,
        format!(
            "stage 3 uploaded unexpected part {} on ({}, {}) max_ts={}",
            late_meta.part_id,
            late_meta.tablet_id.0,
            late_meta.scope_id.0,
            late_meta.time_window.max_ts,
        ),
    )?;
    ensure(
        recorded_parts == 6
            && rescan_delta.archive_puts.attempts == 1
            && rescan_delta.archive_puts.successes == 1
            && rescan_delta.archive_puts.io_failures == 0
            && rescan_delta.archive_puts.verify_failures == 0
            && rescan_delta.put_request_bytes == late_bytes
            && rescan_delta.acknowledged_put_bytes == late_bytes
            && rescan_delta.archive_gets.attempts == 1
            && rescan_delta.archive_gets.successes == 1
            && rescan_delta.archive_gets.io_failures == 0
            && rescan_delta.archive_gets.verify_failures == 0
            && rescan_delta.archive_verified_bytes == late_bytes
            && rescan_delta.archive_receipts == 1
            && rescan_delta.recovery_gets == ColdObjectRequests::default()
            && rescan_delta.recovery_receipts == 0
            && rescan_delta.recovery_verified_bytes == 0,
        format!("unexpected stage 3 rescan stats: {rescan_delta:?}"),
    )?;
    Ok((late_meta.part_id, late_bytes))
}

fn verify_stage4_steady(
    archived_len: usize,
    recorded_parts: usize,
    steady_delta: ColdObjectStats,
) -> Result<()> {
    ensure(
        archived_len == 0 && steady_delta == ColdObjectStats::default() && recorded_parts == 6,
        format!(
            "unexpected stage 4 steady rescan: archived={archived_len} recorded={recorded_parts} delta={steady_delta:?}",
        ),
    )?;
    Ok(())
}

struct Stage1Fixture {
    receipts: ReceiptMap,
    archived_bytes: u64,
    saved_seqs: [(TabletId, u64); 2],
    stats: ColdObjectStats,
    late_spec: RouteSpec,
    late_ts: i64,
    late_seq: u64,
}

fn run_stage1_archive(store: &Path, objects: &Path) -> Result<Stage1Fixture> {
    let pool = open_pool(store)?;
    register_tablets(&pool)?;
    let mut maintenance = OnlineMaintenance::default();
    seed_initial_parts(&pool, &mut maintenance)?;

    let tier = open_tier(objects)?;
    let mut driver = open_routes(&pool, &tier)?;
    let outcome = drive_until_clean(&mut driver)?;
    let stats = tier.object_stats().ok_or("missing stage 1 object stats")?;
    let (receipts, _, archived_bytes) =
        verify_stage1_receipts(outcome.archived, driver.recorded_parts())?;
    for spec in ROUTE_SPECS {
        check_route_progress(
            "stage1_archive_drain",
            &outcome.progress,
            spec,
            spec.expected_stage1_archived as u64,
        )?;
    }
    verify_stage1_stats(stats, archived_bytes)?;
    drop(driver);

    // Seal one expired part on ROUTE_C after stop/drain closes admission.
    let (late_spec, late_ts, late_seq) = seal_late_unarchived(&pool, &mut maintenance)?;
    let saved_seqs = committed_seqs(&pool)?;
    Ok(Stage1Fixture {
        receipts,
        archived_bytes,
        saved_seqs,
        stats,
        late_spec,
        late_ts,
        late_seq,
    })
}

fn print_stage1_fixture(fixture: &Stage1Fixture) {
    print_stage_stats("archive_drain", fixture.stats);
    println!(
        "post_drain_unarchived route={} tablet={} scope={} ts_ms={} seq={} objects_on_disk=5",
        fixture.late_spec.name,
        fixture.late_spec.route.0 .0,
        fixture.late_spec.route.1 .0,
        fixture.late_ts,
        fixture.late_seq,
    );
}

fn verify_retained_originals(
    store: &Path,
    objects: &Path,
    pool: &Pool,
    expected_objects: usize,
) -> Result<(usize, usize)> {
    let (t1_parts, t2_parts) = {
        let db = pool.lock();
        (db.l1_parts(TABLET_1)?, db.l1_parts(TABLET_2)?)
    };
    ensure(
        t1_parts.len() == 6 && t2_parts.len() == 3,
        format!(
            "unexpected retained local L1 part counts: t1={} t2={}",
            t1_parts.len(),
            t2_parts.len()
        ),
    )?;
    for part in t1_parts.iter().chain(&t2_parts) {
        let path = store.join(l1_part_filename(part.part_id));
        let meta = fs::metadata(&path)?;
        ensure(
            meta.is_file() && meta.len() > 0,
            format!("missing or empty retained local L1 part {}", part.part_id),
        )?;
    }
    let object_count = fs::read_dir(objects)?.count();
    ensure(
        object_count == expected_objects,
        format!("expected {expected_objects} objects in DirectoryObjects, got {object_count}"),
    )?;
    Ok((t1_parts.len() + t2_parts.len(), object_count))
}

fn verify_retained_originals_and_objects(
    store: &Path,
    objects: &Path,
    pool: &Pool,
) -> Result<(usize, usize)> {
    verify_retained_originals(store, objects, pool, 6)
}

fn run_default() -> Result<()> {
    let store = tempfile::tempdir()?;
    let objects = tempfile::tempdir()?;

    // Stage 1: multi-tablet per-route retention archive, clean stop/drain, then seal one late
    // expired part on ROUTE_C before shutdown so reopen recovery must leave it unconfirmed.
    let stage1 = run_stage1_archive(store.path(), objects.path())?;
    print_stage1_fixture(&stage1);
    let Stage1Fixture {
        receipts: stage1_receipts,
        archived_bytes: stage1_bytes,
        saved_seqs,
        ..
    } = stage1;

    // Stage 2: reopen the same on-disk pool and object store with an empty incremental session.
    // Recover receipts page by page via recheck_page without pre-populating any part table.
    let pool = open_pool(store.path())?;
    verify_reopened_committed_seqs(&pool, saved_seqs)?;
    let tier = open_tier(objects.path())?;
    let mut driver = open_routes(&pool, &tier)?;
    ensure(
        driver.recorded_parts() == 0,
        "fresh reopened session unexpectedly started with recorded parts",
    )?;

    let before_recover = tier.object_stats().ok_or("missing pre-recovery stats")?;
    let mut recovered_part_ids = BTreeSet::new();
    let mut unconfirmed_part_ids = BTreeSet::new();
    let mut remaining_stage1 = stage1_receipts;

    for spec in ROUTE_SPECS {
        let recovery = recover_route_paged(&mut driver, spec)?;
        verify_route_recovery(
            spec,
            &recovery,
            &mut remaining_stage1,
            &mut recovered_part_ids,
            &mut unconfirmed_part_ids,
        )?;
        println!(
            "route_recovery route={} tablet={} scope={} retention_ms={} pages={} examined={} recovered={} unconfirmed={} (failed={} stale={}) charged_bytes={} verified_bytes={}",
            spec.name,
            spec.route.0 .0,
            spec.route.1 .0,
            spec.retention_ms,
            recovery.pages,
            recovery.examined,
            recovery.recovered.len(),
            recovery.unconfirmed(),
            recovery.failed.len(),
            recovery.stale.len(),
            recovery.charged_bytes,
            recovery.verified_bytes(),
        );
    }

    let after_recover = tier.object_stats().ok_or("missing post-recovery stats")?;
    let recover_delta = diff_object_stats(before_recover, after_recover)?;
    verify_stage2_recovery(
        &remaining_stage1,
        &recovered_part_ids,
        &unconfirmed_part_ids,
        driver.recorded_parts(),
        recover_delta,
        stage1_bytes,
    )?;
    print_stage_stats("reopen_recover", recover_delta);

    // Stage 3: ordinary rescan via run_background_with_route_retention.
    // All 5 recovered parts must incur zero re-uploads; only the 1 unconfirmed part is uploaded.
    let rescan = drive_until_clean(&mut driver)?;
    let after_rescan = tier.object_stats().ok_or("missing stage 3 stats")?;
    let rescan_delta = diff_object_stats(after_recover, after_rescan)?;
    let (late_part_id, _) = verify_stage3_rescan(
        &rescan.archived,
        &recovered_part_ids,
        &unconfirmed_part_ids,
        driver.recorded_parts(),
        rescan_delta,
    )?;
    for spec in ROUTE_SPECS {
        check_route_progress(
            "stage3_rescan_after_recovery",
            &rescan.progress,
            spec,
            spec.expected_unconfirmed as u64,
        )?;
    }
    print_stage_stats("rescan_after_recovery", rescan_delta);
    println!(
        "rescan_verification recovered_reuploaded=0 unconfirmed_uploaded=1 uploaded_part_id={late_part_id} recorded_parts={}",
        driver.recorded_parts()
    );

    // Stage 4: steady-state ordinary rescan confirms zero PUT, zero GET, and zero bytes.
    let steady = drive_until_clean(&mut driver)?;
    let after_steady = tier.object_stats().ok_or("missing stage 4 stats")?;
    let steady_delta = diff_object_stats(after_rescan, after_steady)?;
    verify_stage4_steady(steady.archived.len(), driver.recorded_parts(), steady_delta)?;
    for spec in ROUTE_SPECS {
        check_route_progress("stage4_steady_rescan", &steady.progress, spec, 0)?;
    }
    print_stage_stats("rescan_steady_zero_reupload", steady_delta);

    // Confirm all local L1 originals stay intact on disk (no local reclamation) and only the 6
    // expired parts were published to DirectoryObjects.
    let (retained_local_l1, object_count) =
        verify_retained_originals_and_objects(store.path(), objects.path(), &pool)?;
    println!(
        "verified tablets=2 routes=3 retained_local_l1={retained_local_l1} archived_objects={object_count} hot_controls=3 recovered_reuploaded=0",
    );
    Ok(())
}

fn main() -> Result<()> {
    match parse_mode()? {
        Mode::Default => run_default(),
        Mode::Progress => progress::run(),
        Mode::Resume => resume::run(),
        Mode::ResumeLimited {
            budget,
            max_gets,
            routes,
        } => limited::run(budget, max_gets, routes),
    }
}
