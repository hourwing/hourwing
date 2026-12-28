// SPDX-License-Identifier: Apache-2.0

use super::{
    check_route_progress, diff_object_stats, drive_until_clean, ensure, on_worker, open_pool,
    open_routes, open_tier, print_stage1_fixture, print_stage_stats, route_spec,
    run_stage1_archive, through_ms, verify_reopened_committed_seqs,
    verify_retained_originals_and_objects, verify_stage2_recovery, verify_stage3_rescan,
    verify_stage4_steady, ReceiptMap, Result, RouteKey, RouteSpec, Routes, Stage1Fixture, Tier,
    AUTHORIZED, DAY_MS, MAX_PART_BYTES, NOW_MS, ROUTE_A, ROUTE_B, ROUTE_C, ROUTE_RETENTIONS,
    ROUTE_SPECS,
};
use hourwing_tablet_contract::{ContractError, SingleScopePartMeta};
use hourwing_tablet_store::{
    l1_part::cold::{ArchiveBudget, ArchiveOutcome, ArchivedPart, ColdObjectStats},
    l1_part_filename,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Display,
    fs,
};

pub(super) type WorkerResult<T> = std::result::Result<T, String>;

pub(super) const RESUME_ROUND_LIMIT: ArchiveBudget = ArchiveBudget {
    parts: 3,
    bytes: MAX_PART_BYTES,
};
pub(super) const MAX_RECOVERY_ROUNDS: usize = 32;
const TOPUP_ROWS_ONLY: ArchiveBudget = ArchiveBudget {
    parts: 15,
    bytes: 0,
};
const TOPUP_BYTES_AND_ROWS: ArchiveBudget = ArchiveBudget {
    parts: 12,
    bytes: MAX_PART_BYTES,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ExitReason {
    Completed,
    BudgetExhaustedNoTopup,
    NoProgress,
    RoundLimitExceeded,
}

impl ExitReason {
    fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::BudgetExhaustedNoTopup => "budget_exhausted_no_topup",
            Self::NoProgress => "no_progress",
            Self::RoundLimitExceeded => "round_limit_exceeded",
        }
    }
}

#[derive(Clone, Copy)]
struct TopupStep {
    expect_rows_exhausted: bool,
    expect_bytes_exhausted: bool,
    expected_min_needed_bytes: Option<usize>,
    extra: ArchiveBudget,
}

#[derive(Default)]
struct RouteWalkState {
    through_ms: Option<i64>,
    turns: usize,
    examined: usize,
    charged_bytes: usize,
    deferred_turns: usize,
    walk_complete: bool,
    recovered: Vec<(SingleScopePartMeta, ArchivedPart)>,
    failed: Vec<(SingleScopePartMeta, ContractError)>,
    stale: Vec<SingleScopePartMeta>,
    route_errors: Vec<String>,
}

impl RouteWalkState {
    fn unconfirmed(&self) -> usize {
        self.failed.len() + self.stale.len()
    }

    fn verified_bytes(&self) -> u64 {
        self.recovered
            .iter()
            .map(|(_, receipt)| receipt.bytes() as u64)
            .sum()
    }

    fn recovery_clean(&self) -> bool {
        self.walk_complete && self.unconfirmed() == 0 && self.route_errors.is_empty()
    }
}

struct RoundRecord {
    round_num: usize,
    routes_visited: usize,
    charged_rows: usize,
    charged_bytes: usize,
    used: ArchiveBudget,
    remaining: ArchiveBudget,
    limit: ArchiveBudget,
    more: bool,
    budget_exhausted: bool,
    rows_exhausted: bool,
    bytes_exhausted: bool,
    has_failures: bool,
    deferred_routes: usize,
    min_needed_bytes: Option<usize>,
    delta: ColdObjectStats,
}

struct ReplenishRecord {
    after_round: usize,
    topup_index: usize,
    rows_exhausted: bool,
    bytes_exhausted: bool,
    min_needed_bytes: Option<usize>,
    extra: ArchiveBudget,
    remaining_before: ArchiveBudget,
    remaining_after: ArchiveBudget,
    limit_after: ArchiveBudget,
}

struct BudgetedRun {
    exit_reason: ExitReason,
    rounds: usize,
    walk_complete: bool,
    has_failures_any_round: bool,
    rows_exhausted_events: usize,
    bytes_exhausted_events: usize,
    topups_applied: usize,
    used: ArchiveBudget,
    remaining: ArchiveBudget,
    limit: ArchiveBudget,
    first_round_routes: Vec<RouteKey>,
    route_states: BTreeMap<RouteKey, RouteWalkState>,
    round_logs: Vec<RoundRecord>,
    replenish_logs: Vec<ReplenishRecord>,
    stats_delta: ColdObjectStats,
}

pub(super) fn check_worker(cond: bool, msg: impl Display) -> WorkerResult<()> {
    if cond {
        Ok(())
    } else {
        Err(msg.to_string())
    }
}

pub(super) fn fmt_opt_bytes(value: Option<usize>) -> String {
    match value {
        Some(bytes) => bytes.to_string(),
        None => "none".to_string(),
    }
}

fn receipt_bytes(receipts: &ReceiptMap, route: RouteKey, max_ts: i64) -> Result<usize> {
    let key = (route.0, route.1, max_ts);
    receipts
        .get(&key)
        .map(|(_, bytes)| *bytes)
        .ok_or_else(|| format!("missing stage 1 receipt for {key:?}").into())
}

pub(super) fn initial_budget_for_stage1(receipts: &ReceiptMap) -> Result<(ArchiveBudget, usize)> {
    let a_10 = receipt_bytes(receipts, ROUTE_A, 10 * DAY_MS)?;
    let a_20 = receipt_bytes(receipts, ROUTE_A, 20 * DAY_MS)?;
    let b_2 = receipt_bytes(receipts, ROUTE_B, 2 * DAY_MS)?;
    let b_12 = receipt_bytes(receipts, ROUTE_B, 12 * DAY_MS)?;
    let c_10 = receipt_bytes(receipts, ROUTE_C, 10 * DAY_MS)?;
    let min_deferred_bytes = a_20.min(b_12).min(c_10);
    ensure(
        min_deferred_bytes > 1,
        format!("unexpected small deferred part length: {min_deferred_bytes}"),
    )?;
    let bytes = a_10
        .checked_add(b_2)
        .and_then(|sum| sum.checked_add(min_deferred_bytes - 1))
        .ok_or("initial resume byte budget overflow")?;
    ensure(
        bytes < MAX_PART_BYTES,
        format!("initial resume byte budget {bytes} exceeded MAX_PART_BYTES {MAX_PART_BYTES}"),
    )?;
    Ok((
        ArchiveBudget {
            parts: AUTHORIZED.len(),
            bytes,
        },
        min_deferred_bytes,
    ))
}

fn drive_budgeted_recovery(
    driver: &mut Routes<'_>,
    tier: &Tier,
    initial_budget: ArchiveBudget,
    topup_plan: &[TopupStep],
) -> Result<BudgetedRun> {
    let plan = topup_plan.to_vec();
    let run = on_worker(move || -> WorkerResult<BudgetedRun> {
        let start_stats = tier
            .object_stats()
            .ok_or_else(|| "missing pre-recovery object stats".to_string())?;
        let mut walk = driver
            .start_recovery_with_route_retention(NOW_MS, &ROUTE_RETENTIONS)
            .map_err(|err| err.to_string())?
            .with_budget(initial_budget);

        let mut route_states: BTreeMap<RouteKey, RouteWalkState> = ROUTE_SPECS
            .iter()
            .map(|spec| (spec.route, RouteWalkState::default()))
            .collect();
        let mut round_logs = Vec::new();
        let mut replenish_logs = Vec::new();
        let mut first_round_routes = Vec::new();
        let mut rounds = 0usize;
        let mut has_failures_any_round = false;
        let mut rows_exhausted_events = 0usize;
        let mut bytes_exhausted_events = 0usize;
        let mut topups_applied = 0usize;

        let exit_reason = loop {
            if rounds >= MAX_RECOVERY_ROUNDS {
                break ExitReason::RoundLimitExceeded;
            }
            let before_round = tier
                .object_stats()
                .ok_or_else(|| "missing pre-round object stats".to_string())?;
            let round = walk
                .recheck_round(RESUME_ROUND_LIMIT)
                .map_err(|err| err.to_string())?;
            let after_round = tier
                .object_stats()
                .ok_or_else(|| "missing post-round object stats".to_string())?;
            let delta = diff_object_stats(before_round, after_round).map_err(|e| e.to_string())?;
            rounds += 1;

            check_worker(
                round.round.charged_rows <= RESUME_ROUND_LIMIT.parts
                    && round.round.charged_bytes <= RESUME_ROUND_LIMIT.bytes,
                format!(
                    "round {rounds} exceeded per-round limit: rows={} bytes={}",
                    round.round.charged_rows, round.round.charged_bytes
                ),
            )?;
            let limit = walk.limit();
            check_worker(
                round.used == walk.used()
                    && round.remaining == walk.remaining()
                    && round.used.parts + round.remaining.parts == limit.parts
                    && round.used.bytes + round.remaining.bytes == limit.bytes
                    && round.round.more == walk.more()
                    && round.budget_exhausted == walk.budget_exhausted(),
                format!("round {rounds} budget accounting mismatch against walk state"),
            )?;

            let round_is_complete = round.is_complete();
            let round_has_failures = round.has_failures();
            has_failures_any_round |= round_has_failures;
            let routes_visited = round.round.routes.len();
            let mut deferred_routes = 0usize;

            for turn in round.round.routes {
                let route = (turn.tablet_id, turn.scope_id);
                if rounds == 1 {
                    first_round_routes.push(route);
                }
                let spec = route_spec(route).map_err(|e| e.to_string())?;
                let expected_cutoff =
                    through_ms(NOW_MS, spec.retention_ms).map_err(|e| e.to_string())?;
                check_worker(
                    turn.through_ms == expected_cutoff,
                    format!(
                        "cutoff mismatch on {}: got {} expected {expected_cutoff}",
                        spec.name, turn.through_ms
                    ),
                )?;

                let state = route_states
                    .get_mut(&route)
                    .ok_or_else(|| format!("missing walk state for {}", spec.name))?;
                if let Some(prev) = state.through_ms {
                    check_worker(
                        prev == turn.through_ms,
                        format!(
                            "cutoff drifted on {}: {prev} -> {}",
                            spec.name, turn.through_ms
                        ),
                    )?;
                } else {
                    state.through_ms = Some(turn.through_ms);
                }
                state.turns += 1;
                state.examined += turn.charged_rows;
                state.charged_bytes += turn.charged_bytes;
                if turn.deferred {
                    state.deferred_turns += 1;
                    deferred_routes += 1;
                }
                for item in turn.items {
                    check_worker(
                        (item.meta.tablet_id, item.meta.scope_id) == route
                            && item.meta.time_window.max_ts <= turn.through_ms,
                        format!(
                            "part {} outside route or cutoff on {}: max_ts={} cutoff={}",
                            item.meta.part_id,
                            spec.name,
                            item.meta.time_window.max_ts,
                            turn.through_ms
                        ),
                    )?;
                    match item.outcome {
                        ArchiveOutcome::Archived(receipt) => {
                            state.recovered.push((item.meta, receipt));
                        }
                        ArchiveOutcome::Failed(err) => {
                            state.failed.push((item.meta, err));
                        }
                        ArchiveOutcome::Stale => {
                            state.stale.push(item.meta);
                        }
                    }
                }
                match turn.more {
                    Ok(true) => {}
                    Ok(false) => {
                        state.walk_complete = true;
                    }
                    Err(err) => {
                        state.route_errors.push(err.to_string());
                    }
                }
            }

            round_logs.push(RoundRecord {
                round_num: rounds,
                routes_visited,
                charged_rows: round.round.charged_rows,
                charged_bytes: round.round.charged_bytes,
                used: round.used,
                remaining: round.remaining,
                limit,
                more: round.round.more,
                budget_exhausted: round.budget_exhausted,
                rows_exhausted: round.rows_exhausted,
                bytes_exhausted: round.bytes_exhausted,
                has_failures: round_has_failures,
                deferred_routes,
                min_needed_bytes: walk.min_needed_bytes(),
                delta,
            });

            if round_is_complete {
                check_worker(
                    !round.round.more
                        && !walk.more()
                        && !round.budget_exhausted
                        && !round.rows_exhausted
                        && !round.bytes_exhausted,
                    "completed walk still reported pending routes or budget exhaustion",
                )?;
                let before_done = tier
                    .object_stats()
                    .ok_or_else(|| "missing post-complete object stats".to_string())?;
                let after_done = walk
                    .recheck_round(RESUME_ROUND_LIMIT)
                    .map_err(|err| err.to_string())?;
                let done_stats = tier
                    .object_stats()
                    .ok_or_else(|| "missing idempotent-complete object stats".to_string())?;
                let done_delta =
                    diff_object_stats(before_done, done_stats).map_err(|e| e.to_string())?;
                check_worker(
                    after_done.is_complete()
                        && !after_done.budget_exhausted
                        && after_done.round.routes.is_empty()
                        && after_done.round.charged_rows == 0
                        && after_done.round.charged_bytes == 0
                        && done_delta == ColdObjectStats::default(),
                    "post-complete recheck_round unexpectedly performed work",
                )?;
                break ExitReason::Completed;
            }

            if round.budget_exhausted {
                if round.rows_exhausted {
                    rows_exhausted_events += 1;
                }
                if round.bytes_exhausted {
                    bytes_exhausted_events += 1;
                }
                let Some(step) = plan.get(topups_applied).copied() else {
                    break ExitReason::BudgetExhaustedNoTopup;
                };
                check_worker(
                    round.rows_exhausted == step.expect_rows_exhausted
                        && round.bytes_exhausted == step.expect_bytes_exhausted,
                    format!(
                        "unexpected exhaustion dimensions at round {rounds}: rows={} bytes={}",
                        round.rows_exhausted, round.bytes_exhausted
                    ),
                )?;
                let min_needed = walk.min_needed_bytes();
                if let Some(expected_need) = step.expected_min_needed_bytes {
                    check_worker(
                        min_needed == Some(expected_need)
                            && expected_need.checked_sub(walk.remaining().bytes) == Some(1),
                        format!(
                            "expected 1-byte shortfall on min_needed_bytes={expected_need}, got min_needed={min_needed:?} remaining_bytes={}",
                            walk.remaining().bytes
                        ),
                    )?;
                }

                // Confirm exhausted walk does not spin, lock, or issue GETs before add_budget.
                let before_stall = tier
                    .object_stats()
                    .ok_or_else(|| "missing pre-stall object stats".to_string())?;
                let stalled = walk
                    .recheck_round(RESUME_ROUND_LIMIT)
                    .map_err(|err| err.to_string())?;
                let after_stall = tier
                    .object_stats()
                    .ok_or_else(|| "missing post-stall object stats".to_string())?;
                let stall_delta =
                    diff_object_stats(before_stall, after_stall).map_err(|e| e.to_string())?;
                check_worker(
                    stalled.round.routes.is_empty()
                        && stalled.round.charged_rows == 0
                        && stalled.round.charged_bytes == 0
                        && !stalled.is_complete()
                        && stalled.budget_exhausted
                        && stalled.rows_exhausted == round.rows_exhausted
                        && stalled.bytes_exhausted == round.bytes_exhausted
                        && stalled.used == round.used
                        && stalled.remaining == round.remaining
                        && stall_delta == ColdObjectStats::default(),
                    format!(
                        "exhausted walk performed unexpected work before add_budget: {stalled:?} delta={stall_delta:?}"
                    ),
                )?;

                let remaining_before = walk.remaining();
                let limit_before = walk.limit();
                walk.add_budget(step.extra).map_err(|err| err.to_string())?;
                let remaining_after = walk.remaining();
                let limit_after = walk.limit();
                check_worker(
                    !walk.budget_exhausted()
                        && walk.min_needed_bytes().is_none()
                        && remaining_after.parts == remaining_before.parts + step.extra.parts
                        && remaining_after.bytes == remaining_before.bytes + step.extra.bytes
                        && limit_after.parts == limit_before.parts + step.extra.parts
                        && limit_after.bytes == limit_before.bytes + step.extra.bytes,
                    "add_budget failed to unblock walk or update remaining/limit",
                )?;
                topups_applied += 1;
                replenish_logs.push(ReplenishRecord {
                    after_round: rounds,
                    topup_index: topups_applied,
                    rows_exhausted: round.rows_exhausted,
                    bytes_exhausted: round.bytes_exhausted,
                    min_needed_bytes: min_needed,
                    extra: step.extra,
                    remaining_before,
                    remaining_after,
                    limit_after,
                });
                continue;
            }

            if routes_visited == 0
                || (round.round.charged_rows == 0 && round.round.charged_bytes == 0)
            {
                break ExitReason::NoProgress;
            }
        };

        let end_stats = tier
            .object_stats()
            .ok_or_else(|| "missing post-recovery object stats".to_string())?;
        let stats_delta = diff_object_stats(start_stats, end_stats).map_err(|e| e.to_string())?;
        let walk_complete = !walk.more();
        let used = walk.used();
        let remaining = walk.remaining();
        let limit = walk.limit();

        Ok(BudgetedRun {
            exit_reason,
            rounds,
            walk_complete,
            has_failures_any_round,
            rows_exhausted_events,
            bytes_exhausted_events,
            topups_applied,
            used,
            remaining,
            limit,
            first_round_routes,
            route_states,
            round_logs,
            replenish_logs,
            stats_delta,
        })
    })??;
    Ok(run)
}

fn verify_route_walk_state(
    spec: RouteSpec,
    state: &RouteWalkState,
    remaining_stage1: &mut ReceiptMap,
    recovered_part_ids: &mut BTreeSet<u64>,
    unconfirmed_part_ids: &mut BTreeSet<u64>,
) -> Result<()> {
    let expected_cutoff = through_ms(NOW_MS, spec.retention_ms)?;
    ensure(
        state.through_ms == Some(expected_cutoff)
            && state.walk_complete
            && state.route_errors.is_empty()
            && state.turns > 0
            && state.examined >= spec.expected_examined
            && state.deferred_turns >= 1
            && state.recovered.len() == spec.expected_recovered
            && state.unconfirmed() == spec.expected_unconfirmed
            && state.stale.is_empty(),
        format!(
            "unexpected budgeted recovery for {}: cutoff={:?} complete={} turns={} examined={} deferred={} recovered={} failed={} stale={} route_errors={}",
            spec.name,
            state.through_ms,
            state.walk_complete,
            state.turns,
            state.examined,
            state.deferred_turns,
            state.recovered.len(),
            state.failed.len(),
            state.stale.len(),
            state.route_errors.len(),
        ),
    )?;
    for (meta, receipt) in &state.recovered {
        ensure(
            (meta.tablet_id, meta.scope_id) == spec.route
                && meta.time_window.max_ts <= expected_cutoff,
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
    for (meta, err) in &state.failed {
        ensure(
            matches!(err, ContractError::StorageIo(_)),
            format!(
                "expected StorageIo for unconfirmed part {}, got {err:?}",
                meta.part_id
            ),
        )?;
        ensure(
            !recovered_part_ids.contains(&meta.part_id)
                && unconfirmed_part_ids.insert(meta.part_id),
            format!(
                "unconfirmed part {} overlapped recovered or duplicate set",
                meta.part_id
            ),
        )?;
    }
    Ok(())
}

pub(super) fn run() -> Result<()> {
    let store = tempfile::tempdir()?;
    let objects = tempfile::tempdir()?;

    // Stage 1: identical multi-tablet, per-route retention archive, clean stop/drain, and one late
    // expired ROUTE_C part sealed after drain closes admission.
    let stage1 = run_stage1_archive(store.path(), objects.path())?;
    print_stage1_fixture(&stage1);
    let Stage1Fixture {
        receipts: stage1_receipts,
        archived_bytes: stage1_bytes,
        saved_seqs,
        ..
    } = stage1;

    // Stage 2: reopen the same on-disk pool and DirectoryObjects with a fresh incremental driver.
    let pool = open_pool(store.path())?;
    verify_reopened_committed_seqs(&pool, saved_seqs)?;
    let tier = open_tier(objects.path())?;
    let mut driver = open_routes(&pool, &tier)?;
    ensure(
        driver.recorded_parts() == 0 && driver.in_flight()? == ArchiveBudget::default(),
        "fresh reopened session unexpectedly started with recorded or in-flight parts",
    )?;

    // Stage 2a: verify bounded non-progress exit when exhausted without authorized replenishment.
    let bounded_exit = drive_budgeted_recovery(&mut driver, &tier, ArchiveBudget::default(), &[])?;
    ensure(
        bounded_exit.exit_reason == ExitReason::BudgetExhaustedNoTopup
            && bounded_exit.rounds == 1
            && !bounded_exit.walk_complete
            && !bounded_exit.has_failures_any_round
            && bounded_exit.rows_exhausted_events == 1
            && bounded_exit.bytes_exhausted_events == 1
            && bounded_exit.topups_applied == 0
            && bounded_exit.used == ArchiveBudget::default()
            && bounded_exit.remaining == ArchiveBudget::default()
            && bounded_exit.stats_delta == ColdObjectStats::default()
            && driver.recorded_parts() == 0
            && driver.in_flight()? == ArchiveBudget::default(),
        format!(
            "unexpected bounded-exit probe: reason={:?} rounds={} complete={} delta={:?}",
            bounded_exit.exit_reason,
            bounded_exit.rounds,
            bounded_exit.walk_complete,
            bounded_exit.stats_delta,
        ),
    )?;
    println!(
        "resume_bounded_exit reason={} rounds={} walk_complete={} recovery_clean=false rows_exhausted=true bytes_exhausted=true used_rows={} remaining_rows={} used_bytes={} remaining_bytes={} gets={}",
        bounded_exit.exit_reason.as_str(),
        bounded_exit.rounds,
        bounded_exit.walk_complete,
        bounded_exit.used.parts,
        bounded_exit.remaining.parts,
        bounded_exit.used.bytes,
        bounded_exit.remaining.bytes,
        bounded_exit.stats_delta.recovery_gets.attempts,
    );

    // Stage 2b: chain start_recovery_with_route_retention(NOW_MS, &ROUTE_RETENTIONS) with
    // with_budget(initial_budget) so recovery hits both row-budget exhaustion and 1-byte
    // cross-route byte-budget exhaustion, verifies zero-I/O anti-spin while exhausted, and
    // resumes from the exact saved positions after explicit add_budget calls.
    let (initial_budget, min_deferred_bytes) = initial_budget_for_stage1(&stage1_receipts)?;
    let topup_plan = [
        TopupStep {
            expect_rows_exhausted: true,
            expect_bytes_exhausted: false,
            expected_min_needed_bytes: None,
            extra: TOPUP_ROWS_ONLY,
        },
        TopupStep {
            expect_rows_exhausted: false,
            expect_bytes_exhausted: true,
            expected_min_needed_bytes: Some(min_deferred_bytes),
            extra: TOPUP_BYTES_AND_ROWS,
        },
    ];
    let before_recover = tier.object_stats().ok_or("missing pre-recovery stats")?;
    let resume_run = drive_budgeted_recovery(&mut driver, &tier, initial_budget, &topup_plan)?;
    let after_recover = tier.object_stats().ok_or("missing post-recovery stats")?;
    let recover_delta = diff_object_stats(before_recover, after_recover)?;

    for record in &resume_run.round_logs {
        println!(
            "resume_round round={} routes={} charged_rows={} charged_bytes={} used_rows={} remaining_rows={} limit_rows={} used_bytes={} remaining_bytes={} limit_bytes={} gets={} (ok={} io_err={} verify_err={}) verified_bytes={} deferred_routes={} more={} budget_exhausted={} (rows={} bytes={}) min_needed_bytes={} has_failures={}",
            record.round_num,
            record.routes_visited,
            record.charged_rows,
            record.charged_bytes,
            record.used.parts,
            record.remaining.parts,
            record.limit.parts,
            record.used.bytes,
            record.remaining.bytes,
            record.limit.bytes,
            record.delta.recovery_gets.attempts,
            record.delta.recovery_gets.successes,
            record.delta.recovery_gets.io_failures,
            record.delta.recovery_gets.verify_failures,
            record.delta.recovery_verified_bytes,
            record.deferred_routes,
            record.more,
            record.budget_exhausted,
            record.rows_exhausted,
            record.bytes_exhausted,
            fmt_opt_bytes(record.min_needed_bytes),
            record.has_failures,
        );
        for topup in resume_run
            .replenish_logs
            .iter()
            .filter(|entry| entry.after_round == record.round_num)
        {
            println!(
                "resume_replenish topup={} after_round={} rows_exhausted={} bytes_exhausted={} anti_spin_gets=0 min_needed_bytes={} add_rows={} add_bytes={} remaining_rows={}->{} remaining_bytes={}->{} limit_rows={} limit_bytes={}",
                topup.topup_index,
                topup.after_round,
                topup.rows_exhausted,
                topup.bytes_exhausted,
                fmt_opt_bytes(topup.min_needed_bytes),
                topup.extra.parts,
                topup.extra.bytes,
                topup.remaining_before.parts,
                topup.remaining_after.parts,
                topup.remaining_before.bytes,
                topup.remaining_after.bytes,
                topup.limit_after.parts,
                topup.limit_after.bytes,
            );
        }
    }

    ensure(
        resume_run.exit_reason == ExitReason::Completed
            && resume_run.walk_complete
            && resume_run.has_failures_any_round
            && resume_run.rows_exhausted_events == 1
            && resume_run.bytes_exhausted_events == 1
            && resume_run.topups_applied == topup_plan.len()
            && resume_run.first_round_routes == AUTHORIZED
            && resume_run.stats_delta == recover_delta,
        format!(
            "unexpected budgeted recovery summary: reason={:?} complete={} failures={} rows_exhausted={} bytes_exhausted={} topups={} first_round={:?}",
            resume_run.exit_reason,
            resume_run.walk_complete,
            resume_run.has_failures_any_round,
            resume_run.rows_exhausted_events,
            resume_run.bytes_exhausted_events,
            resume_run.topups_applied,
            resume_run.first_round_routes,
        ),
    )?;

    let mut recovered_part_ids = BTreeSet::new();
    let mut unconfirmed_part_ids = BTreeSet::new();
    let mut remaining_stage1 = stage1_receipts;
    let mut total_route_examined = 0usize;
    let mut total_route_charged_bytes = 0usize;
    let mut total_route_errors = 0usize;

    for spec in ROUTE_SPECS {
        let state = resume_run
            .route_states
            .get(&spec.route)
            .ok_or_else(|| format!("missing route walk summary for {}", spec.name))?;
        verify_route_walk_state(
            spec,
            state,
            &mut remaining_stage1,
            &mut recovered_part_ids,
            &mut unconfirmed_part_ids,
        )?;
        total_route_examined += state.examined;
        total_route_charged_bytes += state.charged_bytes;
        total_route_errors += state.route_errors.len();
        let expected_clean = spec.expected_unconfirmed == 0;
        ensure(
            state.recovery_clean() == expected_clean,
            format!(
                "unexpected route_recovery_clean for {}: got {} expected {expected_clean}",
                spec.name,
                state.recovery_clean()
            ),
        )?;
        println!(
            "route_recovery route={} tablet={} scope={} retention_ms={} cutoff_through_ms={} turns={} examined={} deferred_turns={} walk_complete={} route_recovery_clean={} recovered={} unconfirmed={} (failed={} stale={} route_err={}) charged_bytes={} verified_bytes={}",
            spec.name,
            spec.route.0 .0,
            spec.route.1 .0,
            spec.retention_ms,
            state.through_ms.ok_or("missing verified cutoff")?,
            state.turns,
            state.examined,
            state.deferred_turns,
            state.walk_complete,
            state.recovery_clean(),
            state.recovered.len(),
            state.unconfirmed(),
            state.failed.len(),
            state.stale.len(),
            state.route_errors.len(),
            state.charged_bytes,
            state.verified_bytes(),
        );
    }

    let late_part_id = *unconfirmed_part_ids
        .iter()
        .next()
        .ok_or("missing unconfirmed late part id")?;
    let late_file_bytes =
        usize::try_from(fs::metadata(store.path().join(l1_part_filename(late_part_id)))?.len())?;
    let stage1_bytes_usize = usize::try_from(stage1_bytes)?;
    let expected_charged_bytes = stage1_bytes_usize
        .checked_add(late_file_bytes)
        .ok_or("expected charged bytes overflow")?;

    ensure(
        resume_run.used.parts == total_route_examined
            && resume_run.used.bytes == total_route_charged_bytes
            && resume_run.used.bytes == expected_charged_bytes
            && resume_run.used.parts + resume_run.remaining.parts == resume_run.limit.parts
            && resume_run.used.bytes + resume_run.remaining.bytes == resume_run.limit.bytes
            && total_route_errors == 0
            && driver.in_flight()? == ArchiveBudget::default(),
        format!(
            "budgeted recovery accounting mismatch: used={:?} remaining={:?} limit={:?} total_examined={total_route_examined} expected_charged_bytes={expected_charged_bytes}",
            resume_run.used, resume_run.remaining, resume_run.limit,
        ),
    )?;

    verify_stage2_recovery(
        &remaining_stage1,
        &recovered_part_ids,
        &unconfirmed_part_ids,
        driver.recorded_parts(),
        recover_delta,
        stage1_bytes,
    )?;
    let recovery_clean = unconfirmed_part_ids.is_empty() && total_route_errors == 0;
    ensure(
        resume_run.walk_complete && !recovery_clean,
        format!(
            "expected walk_complete=true and recovery_clean=false, got walk_complete={} recovery_clean={recovery_clean}",
            resume_run.walk_complete,
        ),
    )?;
    println!(
        "resume_walk_summary exit_reason={} rounds={} walk_complete={} recovery_clean={} topups={} rows_exhausted_events={} bytes_exhausted_events={} used_rows={} remaining_rows={} used_bytes={} remaining_bytes={} recovery_gets={} (ok={} io_err={}) recovered_receipts={} unconfirmed={} route_errors={total_route_errors} recorded_parts={}",
        resume_run.exit_reason.as_str(),
        resume_run.rounds,
        resume_run.walk_complete,
        recovery_clean,
        resume_run.topups_applied,
        resume_run.rows_exhausted_events,
        resume_run.bytes_exhausted_events,
        resume_run.used.parts,
        resume_run.remaining.parts,
        resume_run.used.bytes,
        resume_run.remaining.bytes,
        recover_delta.recovery_gets.attempts,
        recover_delta.recovery_gets.successes,
        recover_delta.recovery_gets.io_failures,
        recovered_part_ids.len(),
        unconfirmed_part_ids.len(),
        driver.recorded_parts(),
    );
    print_stage_stats("reopen_recover", recover_delta);

    // Stage 3: hand back to the same per-route retention background policy.
    // All 5 recovered receipts incur zero re-uploads; only the 1 unconfirmed ROUTE_C part uploads.
    let rescan = drive_until_clean(&mut driver)?;
    let after_rescan = tier.object_stats().ok_or("missing stage 3 stats")?;
    let rescan_delta = diff_object_stats(after_recover, after_rescan)?;
    let (uploaded_part_id, _) = verify_stage3_rescan(
        &rescan.archived,
        &recovered_part_ids,
        &unconfirmed_part_ids,
        driver.recorded_parts(),
        rescan_delta,
    )?;
    ensure(
        uploaded_part_id == late_part_id,
        format!(
            "stage 3 uploaded part {uploaded_part_id}, expected unconfirmed part {late_part_id}"
        ),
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
        "rescan_verification recovered_reuploaded=0 unconfirmed_uploaded=1 uploaded_part_id={uploaded_part_id} recorded_parts={}",
        driver.recorded_parts(),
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

    // Confirm all 9 local L1 originals stay intact on disk (no local reclamation) and only the 6
    // expired parts were published to DirectoryObjects.
    let (retained_local_l1, object_count) =
        verify_retained_originals_and_objects(store.path(), objects.path(), &pool)?;
    println!(
        "verified mode=resume tablets=2 routes=3 retained_local_l1={retained_local_l1} archived_objects={object_count} hot_controls=3 recovered_receipts={} post_reopen_archived=1 recovered_reuploaded=0 walk_complete=true initial_recovery_clean=false",
        recovered_part_ids.len(),
    );
    println!(
        "note walk_vs_recovery=BudgetedRecoveryRound::is_complete() means catalog traversal ended across all routes, not that every expired part was recovered; ROUTE_C finished its walk with 1 unconfirmed StorageIo item until Stage 3 background catch-up uploaded it."
    );
    println!(
        "note budget_resume=with_budget enforces cross-round row and GET byte caps, charges failed GET bodies, preserves exact cursors without false failure on byte shortfalls, refuses to spin while exhausted, and resumes from the saved position after explicit add_budget."
    );
    println!(
        "note scope=local RealFs and DirectoryObjects only; no network, remote object store, background recovery service, crash/power-loss durability, or local L1 original reclamation."
    );
    Ok(())
}
