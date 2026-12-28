// SPDX-License-Identifier: Apache-2.0

use super::{
    check_route_progress, diff_object_stats, drive_until_clean, ensure, on_worker, open_pool,
    open_routes, open_tier, print_stage1_fixture, print_stage_stats,
    resume::{check_worker, fmt_opt_bytes, WorkerResult, MAX_RECOVERY_ROUNDS, RESUME_ROUND_LIMIT},
    route_spec, run_stage1_archive, through_ms, verify_reopened_committed_seqs,
    verify_retained_originals, verify_retained_originals_and_objects, verify_stage2_recovery,
    verify_stage3_rescan, verify_stage4_steady, Result, RouteKey, Routes, Stage1Fixture, Tier,
    LATE_UNARCHIVED_PART, MAX_PART_BYTES, NOW_MS, ROUTE_RETENTIONS, ROUTE_SPECS, SCOPE_C, TABLET_2,
};
use hourwing_tablet_contract::{ContractError, SingleScopePartMeta};
use hourwing_tablet_store::{
    l1_part::cold::{
        ArchiveBudget, ArchiveOutcome, ArchivedPart, ColdObjectRequests, ColdObjectStats,
    },
    l1_part_filename,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
};

#[path = "limited/get_limit.rs"]
mod get_limit;
#[path = "limited/subset.rs"]
mod subset;

pub(super) use get_limit::MAX_LIMITED_GETS;
pub(super) use subset::parse_routes_arg;

use get_limit::{expected_remaining_gets, fmt_opt_gets, wait_reason_label};
use subset::{
    fmt_route_list, partition_route_specs, validate_selected_routes,
    verify_selected_stage2_complete, verify_unselected_receipts_untouched,
};

pub(super) const MAX_LIMITED_ROWS: usize = 1024;
pub(super) const MAX_LIMITED_BYTES: usize = 16 * MAX_PART_BYTES;

const UNREGISTERED_ROUTE: RouteKey = (TABLET_2, SCOPE_C);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LimitedExitReason {
    CatalogComplete,
    BudgetExhausted,
    NoProgress,
    RoundLimitExceeded,
}

impl LimitedExitReason {
    fn as_str(self) -> &'static str {
        match self {
            Self::CatalogComplete => "catalog_complete",
            Self::BudgetExhausted => "budget_exhausted",
            Self::NoProgress => "no_progress",
            Self::RoundLimitExceeded => "round_limit_exceeded",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct RouteProgressView {
    route: RouteKey,
    through_ms: i64,
    turns: usize,
    charged_rows: usize,
    charged_bytes: usize,
    charged_gets: usize,
    verified: usize,
    verified_bytes: usize,
    failed: usize,
    stale: usize,
    unconfirmed: usize,
    deferred: usize,
    pending: bool,
    waiting_budget: bool,
    rows_exhausted: bool,
    bytes_exhausted: bool,
    gets_exhausted: bool,
    min_needed_bytes: Option<usize>,
    catalog_done: bool,
    route_failed: bool,
    has_failures: bool,
    catalog_walk_clean: bool,
}

impl RouteProgressView {
    fn wait_reason(&self) -> &'static str {
        wait_reason_label(
            self.pending,
            self.route_failed,
            self.rows_exhausted,
            self.bytes_exhausted,
            self.gets_exhausted,
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct WalkProgressView {
    used: ArchiveBudget,
    remaining: ArchiveBudget,
    limit: ArchiveBudget,
    charged_gets: usize,
    remaining_gets: Option<usize>,
    limit_gets: Option<usize>,
    more: bool,
    is_complete: bool,
    all_catalog_done: bool,
    budget_exhausted: bool,
    rows_exhausted: bool,
    bytes_exhausted: bool,
    gets_exhausted: bool,
    min_needed_bytes: Option<usize>,
    has_failures: bool,
    all_catalog_walks_clean: bool,
    verified: usize,
    verified_bytes: usize,
    failed: usize,
    stale: usize,
    unconfirmed: usize,
    deferred: usize,
    routes: Vec<RouteProgressView>,
}

impl WalkProgressView {
    fn wait_reason(&self) -> &'static str {
        wait_reason_label(
            self.more,
            false,
            self.rows_exhausted,
            self.bytes_exhausted,
            self.gets_exhausted,
        )
    }

    fn route_failed_count(&self) -> usize {
        self.routes
            .iter()
            .filter(|route| route.route_failed)
            .count()
    }
}

#[derive(Default)]
struct RouteObserved {
    turns: usize,
    charged_rows: usize,
    charged_bytes: usize,
    deferred: usize,
    catalog_done: bool,
    route_failed: bool,
    recovered: Vec<(SingleScopePartMeta, ArchivedPart)>,
    failed: Vec<(SingleScopePartMeta, ContractError)>,
    stale: Vec<SingleScopePartMeta>,
}

impl RouteObserved {
    fn verified_bytes(&self) -> usize {
        self.recovered
            .iter()
            .map(|(_, receipt)| receipt.bytes())
            .sum()
    }
}

struct LimitedRoundRecord {
    round_num: usize,
    routes_visited: usize,
    charged_rows: usize,
    charged_bytes: usize,
    charged_gets: usize,
    progress: WalkProgressView,
    delta: ColdObjectStats,
}

struct LimitedWalkRun {
    exit_reason: LimitedExitReason,
    rounds: usize,
    final_progress: WalkProgressView,
    observed: BTreeMap<RouteKey, RouteObserved>,
    round_logs: Vec<LimitedRoundRecord>,
    stats_delta: ColdObjectStats,
}

struct RescanSummary {
    rescan_delta: ColdObjectStats,
    steady_delta: ColdObjectStats,
    uploaded_part_id: u64,
}

struct LimitedReport {
    budget: ArchiveBudget,
    max_gets: Option<usize>,
    selected_routes: Option<Vec<RouteKey>>,
    exit_reason: LimitedExitReason,
    rounds: usize,
    final_progress: WalkProgressView,
    round_logs: Vec<LimitedRoundRecord>,
    recover_delta: ColdObjectStats,
    recorded_parts_after_recovery: usize,
    recorded_parts_final: usize,
    retained_local_l1: usize,
    archived_objects: usize,
    rescan: Option<RescanSummary>,
}

impl LimitedReport {
    fn stop_reason(&self) -> &'static str {
        match self.exit_reason {
            LimitedExitReason::CatalogComplete => "catalog_complete",
            LimitedExitReason::BudgetExhausted => self.final_progress.wait_reason(),
            LimitedExitReason::NoProgress => "no_progress",
            LimitedExitReason::RoundLimitExceeded => "round_limit_exceeded",
        }
    }
}

macro_rules! verify_and_capture_progress {
    ($walk:expr, $budget:expr, $max_gets:expr, $participating:expr, $unselected:expr, $observed:expr) => {{
        let snap = $walk.progress();
        let expected_rem_gets =
            expected_remaining_gets($max_gets, snap.charged_gets).map_err(|err| err.to_string())?;
        check_worker(
            snap.used == $walk.used()
                && snap.remaining == $walk.remaining()
                && snap.limit == $walk.limit()
                && snap.limit == $budget
                && snap.used.parts + snap.remaining.parts == $budget.parts
                && snap.used.bytes + snap.remaining.bytes == $budget.bytes
                && snap.charged_gets == $walk.charged_gets()
                && snap.remaining_gets == $walk.remaining_gets()
                && snap.remaining_gets == expected_rem_gets
                && snap.gets_exhausted == $walk.gets_exhausted()
                && snap.gets_exhausted == (snap.more && snap.remaining_gets == Some(0))
                && snap.more == $walk.more()
                && snap.is_complete() == !$walk.more()
                && snap.budget_exhausted == $walk.budget_exhausted()
                && snap.budget_exhausted
                    == (snap.rows_exhausted || snap.bytes_exhausted || snap.gets_exhausted)
                && snap.min_needed_bytes == $walk.min_needed_bytes(),
            format!("walk progress snapshot diverged from BudgetedRecoveryWalk state: {snap:?}"),
        )?;
        check_worker(
            $walk
                .route_progress(UNREGISTERED_ROUTE.0, UNREGISTERED_ROUTE.1)
                .is_none()
                && snap
                    .route(UNREGISTERED_ROUTE.0, UNREGISTERED_ROUTE.1)
                    .is_none(),
            "unregistered route leaked into BudgetedRecoveryProgress snapshot",
        )?;
        for omitted in $unselected.iter() {
            check_worker(
                $walk
                    .route_progress(omitted.route.0, omitted.route.1)
                    .is_none()
                    && snap.route(omitted.route.0, omitted.route.1).is_none(),
                format!(
                    "unselected route {} leaked into BudgetedRecoveryProgress snapshot",
                    omitted.name
                ),
            )?;
        }
        check_worker(
            snap.routes.len() == $participating.len(),
            format!(
                "expected {} participating routes in progress snapshot, got {}",
                $participating.len(),
                snap.routes.len()
            ),
        )?;

        let mut routes = Vec::with_capacity(snap.routes.len());
        let mut total_rows = 0usize;
        let mut total_bytes = 0usize;
        let mut total_gets = 0usize;
        let mut total_verified = 0usize;
        let mut total_verified_bytes = 0usize;
        let mut total_failed = 0usize;
        let mut total_stale = 0usize;
        let mut total_deferred = 0usize;
        let mut all_catalog_done = true;
        let mut any_failures = false;
        let mut all_clean = true;

        for (slot, spec) in snap.routes.iter().zip($participating.iter()) {
            let expected_cutoff =
                through_ms(NOW_MS, spec.retention_ms).map_err(|err| err.to_string())?;
            let direct = $walk
                .route_progress(spec.route.0, spec.route.1)
                .ok_or_else(|| format!("missing route_progress for {}", spec.name))?;
            let obs = $observed
                .get(&spec.route)
                .ok_or_else(|| format!("missing observed route state for {}", spec.name))?;
            let expected_pending = !obs.catalog_done && !obs.route_failed;
            let expected_has_failures =
                obs.route_failed || !obs.failed.is_empty() || !obs.stale.is_empty();
            let expected_clean = obs.catalog_done && !expected_has_failures;
            let expected_route_gets = obs.recovered.len() + obs.failed.len() + obs.stale.len();

            check_worker(
                *slot == direct
                    && snap.route(spec.route.0, spec.route.1) == Some(direct)
                    && (slot.tablet_id, slot.scope_id) == spec.route
                    && slot.through_ms == expected_cutoff
                    && slot.turns == obs.turns
                    && slot.charged_rows == obs.charged_rows
                    && slot.charged_bytes == obs.charged_bytes
                    && slot.charged_gets == expected_route_gets
                    && slot.verified == obs.recovered.len()
                    && slot.verified_bytes == obs.verified_bytes()
                    && slot.failed == obs.failed.len()
                    && slot.stale == obs.stale.len()
                    && slot.unconfirmed() == obs.failed.len() + obs.stale.len()
                    && slot.deferred == obs.deferred
                    && slot.catalog_done == obs.catalog_done
                    && slot.is_catalog_done() == obs.catalog_done
                    && slot.route_failed == obs.route_failed
                    && slot.is_route_failed() == obs.route_failed
                    && slot.is_pending() == expected_pending
                    && slot.is_waiting_budget() == slot.waiting_budget
                    && slot.has_failures() == expected_has_failures
                    && slot.catalog_walk_clean() == expected_clean,
                format!(
                    "route progress snapshot mismatch for {}: {slot:?}",
                    spec.name
                ),
            )?;
            if !slot.is_pending() {
                check_worker(
                    !slot.waiting_budget
                        && !slot.rows_exhausted
                        && !slot.bytes_exhausted
                        && !slot.gets_exhausted
                        && slot.min_needed_bytes.is_none(),
                    format!(
                        "finished route {} still reported budget wait: {slot:?}",
                        spec.name
                    ),
                )?;
            } else {
                check_worker(
                    slot.waiting_budget
                        == (slot.rows_exhausted || slot.bytes_exhausted || slot.gets_exhausted)
                        && slot.rows_exhausted == (snap.remaining.parts == 0)
                        && slot.gets_exhausted == (snap.remaining_gets == Some(0)),
                    format!(
                        "pending route {} wait flags inconsistent: {slot:?}",
                        spec.name
                    ),
                )?;
            }

            total_rows += slot.charged_rows;
            total_bytes += slot.charged_bytes;
            total_gets += slot.charged_gets;
            total_verified += slot.verified;
            total_verified_bytes += slot.verified_bytes;
            total_failed += slot.failed;
            total_stale += slot.stale;
            total_deferred += slot.deferred;
            all_catalog_done &= slot.catalog_done;
            any_failures |= slot.has_failures();
            all_clean &= slot.catalog_walk_clean();

            routes.push(RouteProgressView {
                route: spec.route,
                through_ms: slot.through_ms,
                turns: slot.turns,
                charged_rows: slot.charged_rows,
                charged_bytes: slot.charged_bytes,
                charged_gets: slot.charged_gets,
                verified: slot.verified,
                verified_bytes: slot.verified_bytes,
                failed: slot.failed,
                stale: slot.stale,
                unconfirmed: slot.unconfirmed(),
                deferred: slot.deferred,
                pending: slot.is_pending(),
                waiting_budget: slot.waiting_budget,
                rows_exhausted: slot.rows_exhausted,
                bytes_exhausted: slot.bytes_exhausted,
                gets_exhausted: slot.gets_exhausted,
                min_needed_bytes: slot.min_needed_bytes,
                catalog_done: slot.catalog_done,
                route_failed: slot.route_failed,
                has_failures: slot.has_failures(),
                catalog_walk_clean: slot.catalog_walk_clean(),
            });
        }

        check_worker(
            total_rows == snap.used.parts
                && total_bytes == snap.used.bytes
                && total_gets == snap.charged_gets
                && snap.verified() == total_verified
                && snap.verified_bytes() == total_verified_bytes
                && snap.failed() == total_failed
                && snap.stale() == total_stale
                && snap.unconfirmed() == total_failed + total_stale
                && snap.deferred() == total_deferred
                && snap.all_catalog_done() == all_catalog_done
                && snap.has_failures() == any_failures
                && snap.all_catalog_walks_clean() == all_clean,
            format!("walk progress totals diverged from per-route snapshots: {snap:?}"),
        )?;

        let view = WalkProgressView {
            used: snap.used,
            remaining: snap.remaining,
            limit: snap.limit,
            charged_gets: snap.charged_gets,
            remaining_gets: snap.remaining_gets,
            limit_gets: $max_gets,
            more: snap.more,
            is_complete: snap.is_complete(),
            all_catalog_done: snap.all_catalog_done(),
            budget_exhausted: snap.budget_exhausted,
            rows_exhausted: snap.rows_exhausted,
            bytes_exhausted: snap.bytes_exhausted,
            gets_exhausted: snap.gets_exhausted,
            min_needed_bytes: snap.min_needed_bytes,
            has_failures: snap.has_failures(),
            all_catalog_walks_clean: snap.all_catalog_walks_clean(),
            verified: snap.verified(),
            verified_bytes: snap.verified_bytes(),
            failed: snap.failed(),
            stale: snap.stale(),
            unconfirmed: snap.unconfirmed(),
            deferred: snap.deferred(),
            routes,
        };
        (snap, view)
    }};
}

fn drive_limited_recovery(
    driver: &mut Routes<'_>,
    tier: &Tier,
    budget: ArchiveBudget,
    max_gets: Option<usize>,
    selected_routes: Option<&[RouteKey]>,
) -> Result<LimitedWalkRun> {
    let (participating, unselected) = partition_route_specs(selected_routes)?;
    let selected_owned = selected_routes.map(ToOwned::to_owned);
    let run = on_worker(move || -> WorkerResult<LimitedWalkRun> {
        let start_stats = tier
            .object_stats()
            .ok_or_else(|| "missing pre-recovery object stats".to_string())?;
        let started = match selected_owned.as_deref() {
            Some(selected) => driver
                .start_recovery_subset_with_route_retention(NOW_MS, &ROUTE_RETENTIONS, selected)
                .map_err(|err| err.to_string())?,
            None => driver
                .start_recovery_with_route_retention(NOW_MS, &ROUTE_RETENTIONS)
                .map_err(|err| err.to_string())?,
        };
        let mut walk = match max_gets {
            Some(limit) => started.with_budget_and_get_limit(budget, limit),
            None => started.with_budget(budget),
        };
        let mut observed: BTreeMap<RouteKey, RouteObserved> = participating
            .iter()
            .map(|spec| (spec.route, RouteObserved::default()))
            .collect();

        let (initial_snap, initial_view) = verify_and_capture_progress!(
            walk,
            budget,
            max_gets,
            participating,
            unselected,
            observed
        );
        check_worker(
            initial_view.used == ArchiveBudget::default()
                && initial_view.remaining == budget
                && initial_view.charged_gets == 0
                && initial_view.remaining_gets == max_gets
                && initial_view.limit_gets == max_gets
                && initial_view.more
                && !initial_view.is_complete
                && !initial_view.all_catalog_done
                && !initial_view.has_failures
                && initial_view.rows_exhausted == (budget.parts == 0)
                && initial_view.bytes_exhausted == (budget.bytes == 0)
                && initial_view.gets_exhausted == (max_gets == Some(0))
                && initial_view.budget_exhausted
                    == (budget.parts == 0 || budget.bytes == 0 || max_gets == Some(0)),
            format!("unexpected initial limited walk progress: {initial_snap:?}"),
        )?;

        let mut round_logs = Vec::new();
        let mut rounds = 0usize;
        let mut last_view = initial_view;

        let exit_reason = loop {
            if rounds >= MAX_RECOVERY_ROUNDS {
                break LimitedExitReason::RoundLimitExceeded;
            }
            let prev_charged_gets = last_view.charged_gets;
            let before_round = tier
                .object_stats()
                .ok_or_else(|| "missing pre-round object stats".to_string())?;
            let round = walk
                .recheck_round(RESUME_ROUND_LIMIT)
                .map_err(|err| err.to_string())?;
            let after_round = tier
                .object_stats()
                .ok_or_else(|| "missing post-round object stats".to_string())?;
            let delta =
                diff_object_stats(before_round, after_round).map_err(|err| err.to_string())?;
            rounds += 1;

            check_worker(
                round.round.charged_rows <= RESUME_ROUND_LIMIT.parts
                    && round.round.charged_bytes <= RESUME_ROUND_LIMIT.bytes,
                format!(
                    "round {rounds} exceeded per-round limit: rows={} bytes={}",
                    round.round.charged_rows, round.round.charged_bytes
                ),
            )?;

            let round_is_complete = round.is_complete();
            let routes_visited = round.round.routes.len();
            for turn in round.round.routes {
                let route = (turn.tablet_id, turn.scope_id);
                let spec = route_spec(route).map_err(|err| err.to_string())?;
                let expected_cutoff =
                    through_ms(NOW_MS, spec.retention_ms).map_err(|err| err.to_string())?;
                check_worker(
                    turn.through_ms == expected_cutoff,
                    format!(
                        "cutoff mismatch on {}: got {} expected {expected_cutoff}",
                        spec.name, turn.through_ms
                    ),
                )?;
                let obs = observed.get_mut(&route).ok_or_else(|| {
                    format!(
                        "unexpected unselected or unknown route {} in recovery round",
                        spec.name
                    )
                })?;
                obs.turns += 1;
                obs.charged_rows += turn.charged_rows;
                obs.charged_bytes += turn.charged_bytes;
                if turn.deferred {
                    obs.deferred += 1;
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
                            obs.recovered.push((item.meta, receipt));
                        }
                        ArchiveOutcome::Failed(err) => {
                            obs.failed.push((item.meta, err));
                        }
                        ArchiveOutcome::Stale => {
                            obs.stale.push(item.meta);
                        }
                    }
                }
                match turn.more {
                    Ok(true) => {}
                    Ok(false) => {
                        obs.catalog_done = true;
                    }
                    Err(_) => {
                        obs.route_failed = true;
                    }
                }
            }

            let (snap, view) = verify_and_capture_progress!(
                walk,
                budget,
                max_gets,
                participating,
                unselected,
                observed
            );
            let round_charged_gets = view
                .charged_gets
                .checked_sub(prev_charged_gets)
                .ok_or_else(|| {
                    format!(
                        "round {rounds} charged_gets moved backwards: {prev_charged_gets} -> {}",
                        view.charged_gets
                    )
                })?;
            check_worker(
                round.used == view.used
                    && round.remaining == view.remaining
                    && round.charged_gets == view.charged_gets
                    && round.remaining_gets == view.remaining_gets
                    && round.round.more == view.more
                    && round_is_complete == view.is_complete
                    && round.budget_exhausted == view.budget_exhausted
                    && round.rows_exhausted == view.rows_exhausted
                    && round.bytes_exhausted == view.bytes_exhausted
                    && round.gets_exhausted == view.gets_exhausted,
                format!("round {rounds} return fields diverged from progress snapshot"),
            )?;

            round_logs.push(LimitedRoundRecord {
                round_num: rounds,
                routes_visited,
                charged_rows: round.round.charged_rows,
                charged_bytes: round.round.charged_bytes,
                charged_gets: round_charged_gets,
                progress: view.clone(),
                delta,
            });
            last_view = view;

            if round_is_complete {
                check_worker(
                    !round.budget_exhausted
                        && !round.rows_exhausted
                        && !round.bytes_exhausted
                        && !round.gets_exhausted,
                    "completed walk still reported budget exhaustion",
                )?;
                let before_idle = tier
                    .object_stats()
                    .ok_or_else(|| "missing post-complete object stats".to_string())?;
                let after_done = walk
                    .recheck_round(RESUME_ROUND_LIMIT)
                    .map_err(|err| err.to_string())?;
                let after_idle = tier
                    .object_stats()
                    .ok_or_else(|| "missing idempotent-complete object stats".to_string())?;
                let idle_delta =
                    diff_object_stats(before_idle, after_idle).map_err(|err| err.to_string())?;
                check_worker(
                    after_done.is_complete()
                        && !after_done.budget_exhausted
                        && !after_done.gets_exhausted
                        && after_done.round.routes.is_empty()
                        && after_done.round.charged_rows == 0
                        && after_done.round.charged_bytes == 0
                        && after_done.charged_gets == round.charged_gets
                        && after_done.remaining_gets == round.remaining_gets
                        && idle_delta == ColdObjectStats::default()
                        && walk.progress() == snap,
                    "post-complete recheck_round unexpectedly performed work or mutated progress",
                )?;
                break LimitedExitReason::CatalogComplete;
            }

            if round.budget_exhausted {
                // Never auto-replenish in --resume-limited mode; verify one stalled call performs
                // zero catalog work, zero GETs, and leaves the progress snapshot unchanged.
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
                    diff_object_stats(before_stall, after_stall).map_err(|err| err.to_string())?;
                check_worker(
                    stalled.round.routes.is_empty()
                        && stalled.round.charged_rows == 0
                        && stalled.round.charged_bytes == 0
                        && !stalled.is_complete()
                        && stalled.budget_exhausted
                        && stalled.rows_exhausted == round.rows_exhausted
                        && stalled.bytes_exhausted == round.bytes_exhausted
                        && stalled.gets_exhausted == round.gets_exhausted
                        && stalled.used == round.used
                        && stalled.remaining == round.remaining
                        && stalled.charged_gets == round.charged_gets
                        && stalled.remaining_gets == round.remaining_gets
                        && stall_delta == ColdObjectStats::default()
                        && walk.progress() == snap,
                    format!(
                        "exhausted walk performed unexpected work without replenishment: {stalled:?} delta={stall_delta:?}"
                    ),
                )?;
                break LimitedExitReason::BudgetExhausted;
            }

            if routes_visited == 0
                || (round.round.charged_rows == 0
                    && round.round.charged_bytes == 0
                    && round_charged_gets == 0)
            {
                break LimitedExitReason::NoProgress;
            }
        };

        let end_stats = tier
            .object_stats()
            .ok_or_else(|| "missing post-recovery object stats".to_string())?;
        let stats_delta =
            diff_object_stats(start_stats, end_stats).map_err(|err| err.to_string())?;
        Ok(LimitedWalkRun {
            exit_reason,
            rounds,
            final_progress: last_view,
            observed,
            round_logs,
            stats_delta,
        })
    })??;
    Ok(run)
}

fn run_reopened_limited(
    store: &Path,
    objects: &Path,
    stage1: Stage1Fixture,
    budget: ArchiveBudget,
    max_gets: Option<usize>,
    selected_routes: Option<&[RouteKey]>,
) -> Result<LimitedReport> {
    let (participating, unselected) = partition_route_specs(selected_routes)?;
    let participating_set: BTreeSet<RouteKey> =
        participating.iter().map(|spec| spec.route).collect();
    let Stage1Fixture {
        mut receipts,
        archived_bytes: stage1_bytes,
        saved_seqs,
        ..
    } = stage1;
    let expected_selected_bytes: u64 = receipts
        .iter()
        .filter(|&(&(tablet, scope, _), _)| participating_set.contains(&(tablet, scope)))
        .map(|(_, (_, bytes))| *bytes as u64)
        .sum();

    let pool = open_pool(store)?;
    verify_reopened_committed_seqs(&pool, saved_seqs)?;
    let tier = open_tier(objects)?;
    let mut driver = open_routes(&pool, &tier)?;
    ensure(
        driver.recorded_parts() == 0 && driver.in_flight()? == ArchiveBudget::default(),
        "fresh reopened session unexpectedly started with recorded or in-flight parts",
    )?;

    let before_recover = tier.object_stats().ok_or("missing pre-recovery stats")?;
    let walk_run = drive_limited_recovery(&mut driver, &tier, budget, max_gets, selected_routes)?;
    let after_recover = tier.object_stats().ok_or("missing post-recovery stats")?;
    let recover_delta = diff_object_stats(before_recover, after_recover)?;
    ensure(
        walk_run.stats_delta == recover_delta
            && matches!(
                walk_run.exit_reason,
                LimitedExitReason::CatalogComplete | LimitedExitReason::BudgetExhausted
            )
            && driver.in_flight()? == ArchiveBudget::default(),
        format!(
            "unexpected limited recovery outcome: reason={:?} delta={recover_delta:?}",
            walk_run.exit_reason
        ),
    )?;
    ensure(
        walk_run.observed.len() == participating.len(),
        format!(
            "expected {} observed participating routes, got {}",
            participating.len(),
            walk_run.observed.len()
        ),
    )?;

    // Reconcile every observed outcome against Stage 1 receipts and on-disk L1 file lengths.
    let mut recovered_part_ids = BTreeSet::new();
    let mut unconfirmed_part_ids = BTreeSet::new();
    let mut failed_file_bytes = 0usize;

    for spec in &participating {
        let obs = walk_run
            .observed
            .get(&spec.route)
            .ok_or_else(|| format!("missing observed state for {}", spec.name))?;
        let cutoff = through_ms(NOW_MS, spec.retention_ms)?;
        ensure(
            !obs.route_failed && obs.stale.is_empty(),
            format!(
                "unexpected route error or stale items on {}: route_failed={} stale={}",
                spec.name,
                obs.route_failed,
                obs.stale.len()
            ),
        )?;
        for (meta, receipt) in &obs.recovered {
            ensure(
                (meta.tablet_id, meta.scope_id) == spec.route && meta.time_window.max_ts <= cutoff,
                format!(
                    "recovered part {} outside route/cutoff on {}",
                    meta.part_id, spec.name
                ),
            )?;
            let key = (meta.tablet_id, meta.scope_id, meta.time_window.max_ts);
            let (expected_name, expected_bytes) = receipts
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
        for (meta, err) in &obs.failed {
            ensure(
                matches!(err, ContractError::StorageIo(_))
                    && (meta.tablet_id, meta.scope_id) == LATE_UNARCHIVED_PART.0
                    && meta.time_window.max_ts == LATE_UNARCHIVED_PART.1,
                format!(
                    "unexpected failed recovery item on {} part {}: {err:?}",
                    spec.name, meta.part_id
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
            let file_bytes =
                usize::try_from(fs::metadata(store.join(l1_part_filename(meta.part_id)))?.len())?;
            failed_file_bytes = failed_file_bytes
                .checked_add(file_bytes)
                .ok_or("failed recovery byte count overflow")?;
        }
    }

    let progress = &walk_run.final_progress;
    let recorded_parts_after_recovery = driver.recorded_parts();
    let expected_charged_bytes = progress
        .verified_bytes
        .checked_add(failed_file_bytes)
        .ok_or("charged recovery byte count overflow")?;
    let expected_rem_gets = expected_remaining_gets(max_gets, progress.charged_gets)?;
    ensure(
        recorded_parts_after_recovery == progress.verified
            && progress.verified == recovered_part_ids.len()
            && progress.failed == unconfirmed_part_ids.len()
            && progress.stale == 0
            && progress.charged_gets == progress.verified + progress.failed
            && progress.remaining_gets == expected_rem_gets
            && progress.limit_gets == max_gets
            && progress.used.bytes == expected_charged_bytes
            && recover_delta.archive_puts == ColdObjectRequests::default()
            && recover_delta.put_request_bytes == 0
            && recover_delta.acknowledged_put_bytes == 0
            && recover_delta.archive_gets == ColdObjectRequests::default()
            && recover_delta.archive_verified_bytes == 0
            && recover_delta.archive_receipts == 0
            && recover_delta.recovery_gets.attempts == (progress.verified + progress.failed) as u64
            && recover_delta.recovery_gets.attempts == progress.charged_gets as u64
            && recover_delta.recovery_gets.successes == progress.verified as u64
            && recover_delta.recovery_gets.io_failures == progress.failed as u64
            && recover_delta.recovery_gets.verify_failures == 0
            && recover_delta.recovery_receipts == progress.verified as u64
            && recover_delta.recovery_verified_bytes == progress.verified_bytes as u64,
        format!(
            "limited recovery stats mismatch: progress={progress:?} delta={recover_delta:?} recorded={recorded_parts_after_recovery} expected_charged_bytes={expected_charged_bytes}"
        ),
    )?;

    if budget.parts == 0 || budget.bytes == 0 || max_gets == Some(0) {
        ensure(
            walk_run.exit_reason == LimitedExitReason::BudgetExhausted
                && walk_run.rounds == 1
                && !progress.all_catalog_done
                && progress.budget_exhausted
                && progress.rows_exhausted == (budget.parts == 0)
                && progress.bytes_exhausted == (budget.bytes == 0)
                && progress.gets_exhausted == (max_gets == Some(0))
                && progress.used == ArchiveBudget::default()
                && progress.remaining == budget
                && progress.charged_gets == 0
                && progress.remaining_gets == max_gets
                && recover_delta == ColdObjectStats::default(),
            format!(
                "zero-budget run unexpectedly consumed work or GETs: rounds={} progress={progress:?} delta={recover_delta:?}",
                walk_run.rounds
            ),
        )?;
    }

    verify_unselected_receipts_untouched(&receipts, &unselected)?;

    if !progress.all_catalog_done {
        // Bounded exit: traversal did not finish under the caller's cap, so do NOT enter
        // ordinary background rescan or upload anything.
        ensure(
            walk_run.exit_reason == LimitedExitReason::BudgetExhausted
                && progress.more
                && !progress.is_complete
                && progress.budget_exhausted,
            format!("incomplete limited walk did not report budget exhaustion: {progress:?}"),
        )?;
        let (retained_local_l1, archived_objects) =
            verify_retained_originals(store, objects, &pool, 5)?;
        return Ok(LimitedReport {
            budget,
            max_gets,
            selected_routes: selected_routes.map(ToOwned::to_owned),
            exit_reason: walk_run.exit_reason,
            rounds: walk_run.rounds,
            final_progress: walk_run.final_progress,
            round_logs: walk_run.round_logs,
            recover_delta,
            recorded_parts_after_recovery,
            recorded_parts_final: driver.recorded_parts(),
            retained_local_l1,
            archived_objects,
            rescan: None,
        });
    }

    if let Some(selected) = selected_routes {
        // Selection mode never chains into ordinary full rescan, uploads, or deletion even
        // after all selected routes finish their catalog walks.
        ensure(
            walk_run.exit_reason == LimitedExitReason::CatalogComplete
                && progress.is_complete
                && !progress.more
                && !progress.budget_exhausted
                && !progress.rows_exhausted
                && !progress.bytes_exhausted
                && !progress.gets_exhausted,
            format!("completed subset walk had unexpected final progress: {progress:?}"),
        )?;
        verify_selected_stage2_complete(
            &participating,
            &unselected,
            &receipts,
            progress,
            recorded_parts_after_recovery,
            recover_delta,
            expected_selected_bytes,
        )?;
        let (retained_local_l1, archived_objects) =
            verify_retained_originals(store, objects, &pool, 5)?;
        return Ok(LimitedReport {
            budget,
            max_gets,
            selected_routes: Some(selected.to_vec()),
            exit_reason: walk_run.exit_reason,
            rounds: walk_run.rounds,
            final_progress: walk_run.final_progress,
            round_logs: walk_run.round_logs,
            recover_delta,
            recorded_parts_after_recovery,
            recorded_parts_final: driver.recorded_parts(),
            retained_local_l1,
            archived_objects,
            rescan: None,
        });
    }

    // Catalog walk finished across all routes under the cap: verify full Stage 2 recovery,
    // then hand back to ordinary per-route retention rescan and steady-state verification.
    ensure(
        walk_run.exit_reason == LimitedExitReason::CatalogComplete
            && progress.is_complete
            && !progress.more
            && !progress.budget_exhausted
            && !progress.rows_exhausted
            && !progress.bytes_exhausted
            && !progress.gets_exhausted
            && progress.has_failures
            && !progress.all_catalog_walks_clean,
        format!("completed limited walk had unexpected final progress: {progress:?}"),
    )?;
    verify_stage2_recovery(
        &receipts,
        &recovered_part_ids,
        &unconfirmed_part_ids,
        recorded_parts_after_recovery,
        recover_delta,
        stage1_bytes,
    )?;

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
    for spec in ROUTE_SPECS {
        check_route_progress(
            "stage3_rescan_after_recovery",
            &rescan.progress,
            spec,
            spec.expected_unconfirmed as u64,
        )?;
    }

    let steady = drive_until_clean(&mut driver)?;
    let after_steady = tier.object_stats().ok_or("missing stage 4 stats")?;
    let steady_delta = diff_object_stats(after_rescan, after_steady)?;
    verify_stage4_steady(steady.archived.len(), driver.recorded_parts(), steady_delta)?;
    for spec in ROUTE_SPECS {
        check_route_progress("stage4_steady_rescan", &steady.progress, spec, 0)?;
    }

    let (retained_local_l1, archived_objects) =
        verify_retained_originals_and_objects(store, objects, &pool)?;
    Ok(LimitedReport {
        budget,
        max_gets,
        selected_routes: None,
        exit_reason: walk_run.exit_reason,
        rounds: walk_run.rounds,
        final_progress: walk_run.final_progress,
        round_logs: walk_run.round_logs,
        recover_delta,
        recorded_parts_after_recovery,
        recorded_parts_final: driver.recorded_parts(),
        retained_local_l1,
        archived_objects,
        rescan: Some(RescanSummary {
            rescan_delta,
            steady_delta,
            uploaded_part_id,
        }),
    })
}

fn print_limited_report(report: &LimitedReport) -> Result<()> {
    for record in &report.round_logs {
        let p = &record.progress;
        println!(
            "limited_round round={} routes={} charged_rows={} charged_bytes={} charged_gets={} used_rows={} remaining_rows={} limit_rows={} used_bytes={} remaining_bytes={} limit_bytes={} total_charged_gets={} remaining_gets={} limit_gets={} actual_recovery_gets={} (ok={} io_err={} verify_err={}) verified_bytes={} catalog_complete={} budget_exhausted={} wait_reason={} (rows={} bytes={} gets={} min_needed_bytes={}) has_failures={}",
            record.round_num,
            record.routes_visited,
            record.charged_rows,
            record.charged_bytes,
            record.charged_gets,
            p.used.parts,
            p.remaining.parts,
            p.limit.parts,
            p.used.bytes,
            p.remaining.bytes,
            p.limit.bytes,
            p.charged_gets,
            fmt_opt_gets(p.remaining_gets),
            fmt_opt_gets(p.limit_gets),
            record.delta.recovery_gets.attempts,
            record.delta.recovery_gets.successes,
            record.delta.recovery_gets.io_failures,
            record.delta.recovery_gets.verify_failures,
            record.delta.recovery_verified_bytes,
            p.all_catalog_done,
            p.budget_exhausted,
            p.wait_reason(),
            p.rows_exhausted,
            p.bytes_exhausted,
            p.gets_exhausted,
            fmt_opt_bytes(p.min_needed_bytes),
            p.has_failures,
        );
    }

    let p = &report.final_progress;
    for route in &p.routes {
        let spec = route_spec(route.route)?;
        println!(
            "limited_route route={} tablet={} scope={} retention_ms={} cutoff_through_ms={} turns={} verified={} verified_bytes={} unconfirmed={} (failed={} stale={} route_failed={}) catalog_done={} pending={} waiting_budget={} wait_reason={} (rows_exhausted={} bytes_exhausted={} gets_exhausted={} min_needed_bytes={}) has_failures={} catalog_walk_clean={} deferred_turns={} charged_rows={} charged_bytes={} charged_gets={} walk_remaining_rows={} walk_remaining_bytes={} walk_remaining_gets={}",
            spec.name,
            route.route.0 .0,
            route.route.1 .0,
            spec.retention_ms,
            route.through_ms,
            route.turns,
            route.verified,
            route.verified_bytes,
            route.unconfirmed,
            route.failed,
            route.stale,
            route.route_failed,
            route.catalog_done,
            route.pending,
            route.waiting_budget,
            route.wait_reason(),
            route.rows_exhausted,
            route.bytes_exhausted,
            route.gets_exhausted,
            fmt_opt_bytes(route.min_needed_bytes),
            route.has_failures,
            route.catalog_walk_clean,
            route.deferred,
            route.charged_rows,
            route.charged_bytes,
            route.charged_gets,
            p.remaining.parts,
            p.remaining.bytes,
            fmt_opt_gets(p.remaining_gets),
        );
    }

    let entered_ordinary_rescan = report.rescan.is_some();
    let stop_reason = report.stop_reason();
    if let Some(requested) = report.selected_routes.as_deref() {
        ensure(
            report.rescan.is_none(),
            "route selection mode unexpectedly entered ordinary rescan",
        )?;
        let (participating, _) = partition_route_specs(Some(requested))?;
        let participating_routes: Vec<RouteKey> = participating.iter().map(|s| s.route).collect();
        let requested_str = fmt_route_list(requested);
        let participating_str = fmt_route_list(&participating_routes);

        println!(
            "limited_walk_summary route_selection=subset requested_routes={requested_str} participating_routes={participating_str} exit_reason={} stop_reason={stop_reason} rounds={} auto_replenish=false catalog_complete={} walk_complete={} walk_more={} budget_exhausted={} wait_reason={} (rows_exhausted={} bytes_exhausted={} gets_exhausted={} min_needed_bytes={}) has_failures={} all_catalog_walks_clean={} verified={} verified_bytes={} unconfirmed={} (failed={} stale={} route_failed_routes={}) deferred_turns={} used_rows={} remaining_rows={} limit_rows={} used_bytes={} remaining_bytes={} limit_bytes={} charged_gets={} remaining_gets={} limit_gets={} actual_recovery_gets={} (ok={} io_err={} verify_err={}) recovery_verified_bytes={} recorded_parts={} entered_ordinary_rescan=false puts_after_reopen=0 deletes_after_reopen=0 cursor_scope=process_local_only",
            report.exit_reason.as_str(),
            report.rounds,
            p.all_catalog_done,
            p.is_complete,
            p.more,
            p.budget_exhausted,
            p.wait_reason(),
            p.rows_exhausted,
            p.bytes_exhausted,
            p.gets_exhausted,
            fmt_opt_bytes(p.min_needed_bytes),
            p.has_failures,
            p.all_catalog_walks_clean,
            p.verified,
            p.verified_bytes,
            p.unconfirmed,
            p.failed,
            p.stale,
            p.route_failed_count(),
            p.deferred,
            p.used.parts,
            p.remaining.parts,
            p.limit.parts,
            p.used.bytes,
            p.remaining.bytes,
            p.limit.bytes,
            p.charged_gets,
            fmt_opt_gets(p.remaining_gets),
            fmt_opt_gets(p.limit_gets),
            report.recover_delta.recovery_gets.attempts,
            report.recover_delta.recovery_gets.successes,
            report.recover_delta.recovery_gets.io_failures,
            report.recover_delta.recovery_gets.verify_failures,
            report.recover_delta.recovery_verified_bytes,
            report.recorded_parts_after_recovery,
        );
        print_stage_stats("reopen_recover_limited", report.recover_delta);
        println!(
            "rescan_skipped reason=route_subset_mode catalog_complete={} stop_reason={stop_reason} entered_ordinary_rescan=false puts_after_reopen=0 deletes_after_reopen=0 objects_on_disk={} recorded_parts={} cursor_scope=process_local_only",
            p.all_catalog_done,
            report.archived_objects,
            report.recorded_parts_final,
        );
        println!(
            "verified mode=resume_limited_routes requested_routes={requested_str} participating_routes={participating_str} budget_rows={} budget_bytes={} max_gets={} outcome={} stop_reason={stop_reason} catalog_complete={} budget_exhausted={} has_failures={} all_catalog_walks_clean={} entered_ordinary_rescan=false puts_after_reopen=0 deletes_after_reopen=0 tablets=2 registered_routes=3 selected_route_count={} retained_local_l1={} archived_objects={} hot_controls=3 recovered_receipts={} unconfirmed={} charged_rows={} charged_bytes={} charged_gets={} remaining_gets={} actual_recovery_gets={} recovery_verified_bytes={} cursor_scope=process_local_only",
            report.budget.parts,
            report.budget.bytes,
            fmt_opt_gets(report.max_gets),
            report.exit_reason.as_str(),
            p.all_catalog_done,
            p.budget_exhausted,
            p.has_failures,
            p.all_catalog_walks_clean,
            participating_routes.len(),
            report.retained_local_l1,
            report.archived_objects,
            p.verified,
            p.unconfirmed,
            p.used.parts,
            p.used.bytes,
            p.charged_gets,
            fmt_opt_gets(p.remaining_gets),
            report.recover_delta.recovery_gets.attempts,
            report.recover_delta.recovery_verified_bytes,
        );
        println!(
            "note route_selection=--routes invokes ArchiveRoutes::start_recovery_subset_with_route_retention with the full per-route retention policy; only selected routes participate in the walk and progress snapshot (in registration order), unselected routes receive zero recovery GETs, filtered rows on a shared tablet still count toward ROWS (never BYTES or --max-gets), and selection mode never enters ordinary full rescan, uploads, or deletes even when all selected routes finish."
        );
        println!(
            "note cursor_scope=Recovery cursors and BudgetedRecoveryWalk positions are process-local only (tied to the in-memory driver and catalog snapshot); dropping the walk or restarting the process discards cursor positions and requires a fresh recovery walk."
        );
        println!(
            "note no_auto_replenish=--resume-limited never calls add_budget or add_get_budget automatically; when the row, GET byte, or optional --max-gets cap stops traversal before selected routes finish, it exits boundedly without uploading or deleting."
        );
        println!(
            "note get_limit_scope=Optional --max-gets caps recovery-stage GET slots only (via RecoveryWalk::with_budget_and_get_limit); charged_gets (budget slots debited, including failed probes) is reported separately from tier-wide actual_recovery_gets."
        );
        println!(
            "note status_separation=catalog_done, budget_exhausted (rows_exhausted/bytes_exhausted/gets_exhausted), and has_failures (failed/stale/route_failed) are tracked separately; byte-budget deferrals and GET-quota pauses are not failures."
        );
        println!(
            "note scope=local RealFs and DirectoryObjects only; no network, remote object store, background recovery service, crash/power-loss durability, or local L1 original reclamation."
        );
        return Ok(());
    }

    println!(
        "limited_walk_summary exit_reason={} stop_reason={} rounds={} auto_replenish=false catalog_complete={} walk_complete={} walk_more={} budget_exhausted={} wait_reason={} (rows_exhausted={} bytes_exhausted={} gets_exhausted={} min_needed_bytes={}) has_failures={} all_catalog_walks_clean={} verified={} verified_bytes={} unconfirmed={} (failed={} stale={} route_failed_routes={}) deferred_turns={} used_rows={} remaining_rows={} limit_rows={} used_bytes={} remaining_bytes={} limit_bytes={} charged_gets={} remaining_gets={} limit_gets={} actual_recovery_gets={} (ok={} io_err={} verify_err={}) recovery_verified_bytes={} recorded_parts={} entered_ordinary_rescan={} cursor_scope=process_local_only",
        report.exit_reason.as_str(),
        stop_reason,
        report.rounds,
        p.all_catalog_done,
        p.is_complete,
        p.more,
        p.budget_exhausted,
        p.wait_reason(),
        p.rows_exhausted,
        p.bytes_exhausted,
        p.gets_exhausted,
        fmt_opt_bytes(p.min_needed_bytes),
        p.has_failures,
        p.all_catalog_walks_clean,
        p.verified,
        p.verified_bytes,
        p.unconfirmed,
        p.failed,
        p.stale,
        p.route_failed_count(),
        p.deferred,
        p.used.parts,
        p.remaining.parts,
        p.limit.parts,
        p.used.bytes,
        p.remaining.bytes,
        p.limit.bytes,
        p.charged_gets,
        fmt_opt_gets(p.remaining_gets),
        fmt_opt_gets(p.limit_gets),
        report.recover_delta.recovery_gets.attempts,
        report.recover_delta.recovery_gets.successes,
        report.recover_delta.recovery_gets.io_failures,
        report.recover_delta.recovery_gets.verify_failures,
        report.recover_delta.recovery_verified_bytes,
        report.recorded_parts_after_recovery,
        entered_ordinary_rescan,
    );
    print_stage_stats("reopen_recover_limited", report.recover_delta);

    match &report.rescan {
        None => {
            println!(
                "rescan_skipped reason=recovery_walk_incomplete stop_reason={stop_reason} entered_ordinary_rescan=false puts_after_reopen=0 objects_on_disk={} recorded_parts={} cursor_scope=process_local_only",
                report.archived_objects, report.recorded_parts_final,
            );
            println!(
                "verified mode=resume_limited budget_rows={} budget_bytes={} max_gets={} outcome={} stop_reason={} catalog_complete=false budget_exhausted=true has_failures={} entered_ordinary_rescan=false tablets=2 routes=3 retained_local_l1={} archived_objects={} hot_controls=3 recovered_receipts={} unconfirmed={} charged_gets={} remaining_gets={} actual_recovery_gets={} recovery_verified_bytes={} cursor_scope=process_local_only",
                report.budget.parts,
                report.budget.bytes,
                fmt_opt_gets(report.max_gets),
                report.exit_reason.as_str(),
                stop_reason,
                p.has_failures,
                report.retained_local_l1,
                report.archived_objects,
                p.verified,
                p.unconfirmed,
                p.charged_gets,
                fmt_opt_gets(p.remaining_gets),
                report.recover_delta.recovery_gets.attempts,
                report.recover_delta.recovery_verified_bytes,
            );
        }
        Some(rescan) => {
            print_stage_stats("rescan_after_recovery", rescan.rescan_delta);
            println!(
                "rescan_verification recovered_reuploaded=0 unconfirmed_uploaded=1 uploaded_part_id={} recorded_parts={}",
                rescan.uploaded_part_id, report.recorded_parts_final,
            );
            print_stage_stats("rescan_steady_zero_reupload", rescan.steady_delta);
            println!(
                "verified mode=resume_limited budget_rows={} budget_bytes={} max_gets={} outcome={} stop_reason={} catalog_complete=true budget_exhausted=false has_failures={} entered_ordinary_rescan=true tablets=2 routes=3 retained_local_l1={} archived_objects={} hot_controls=3 recovered_receipts={} post_reopen_archived=1 recovered_reuploaded=0 charged_gets={} remaining_gets={} actual_recovery_gets={} recovery_verified_bytes={} cursor_scope=process_local_only",
                report.budget.parts,
                report.budget.bytes,
                fmt_opt_gets(report.max_gets),
                report.exit_reason.as_str(),
                stop_reason,
                p.has_failures,
                report.retained_local_l1,
                report.archived_objects,
                p.verified,
                p.charged_gets,
                fmt_opt_gets(p.remaining_gets),
                report.recover_delta.recovery_gets.attempts,
                report.recover_delta.recovery_verified_bytes,
            );
        }
    }

    println!(
        "note cursor_scope=Recovery cursors and BudgetedRecoveryWalk positions are process-local only (tied to the in-memory driver and catalog snapshot); dropping the walk or restarting the process discards cursor positions and requires a fresh recovery walk."
    );
    println!(
        "note no_auto_replenish=--resume-limited never calls add_budget or add_get_budget automatically; when the row, GET byte, or optional --max-gets cap stops traversal before all routes finish, it exits boundedly without entering ordinary background rescan or uploading."
    );
    println!(
        "note get_limit_scope=Optional --max-gets caps recovery-stage GET slots only (via RecoveryWalk::with_budget_and_get_limit); it never constrains Stage 3/4 ordinary background rescan or uploads, and charged_gets (budget slots debited, including failed probes) is reported separately from tier-wide actual_recovery_gets."
    );
    println!(
        "note status_separation=catalog_done, budget_exhausted (rows_exhausted/bytes_exhausted/gets_exhausted), and has_failures (failed/stale/route_failed) are tracked separately; byte-budget deferrals and GET-quota pauses are not failures."
    );
    println!(
        "note scope=local RealFs and DirectoryObjects only; no network, remote object store, background recovery service, crash/power-loss durability, or local L1 original reclamation."
    );
    Ok(())
}

pub(super) fn run(
    budget: ArchiveBudget,
    max_gets: Option<usize>,
    selected_routes: Option<Vec<RouteKey>>,
) -> Result<()> {
    if let Some(routes) = selected_routes.as_deref() {
        validate_selected_routes(routes)?;
    }

    let store = tempfile::tempdir()?;
    let objects = tempfile::tempdir()?;

    let stage1 = run_stage1_archive(store.path(), objects.path())?;
    if selected_routes.is_none() {
        print_stage1_fixture(&stage1);
    }

    let report = run_reopened_limited(
        store.path(),
        objects.path(),
        stage1,
        budget,
        max_gets,
        selected_routes.as_deref(),
    )?;
    print_limited_report(&report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        parse_mode_from, resume::initial_budget_for_stage1, Mode, ROUTE_A, ROUTE_B, ROUTE_C,
    };

    #[test]
    fn parse_mode_handles_existing_valid_and_rejects_illegal_or_oversized_inputs() -> Result<()> {
        assert_eq!(parse_mode_from(std::iter::empty::<&str>())?, Mode::Default);
        assert_eq!(parse_mode_from(["--progress"])?, Mode::Progress);
        assert_eq!(parse_mode_from(["--resume"])?, Mode::Resume);

        assert_eq!(
            parse_mode_from(["--resume-limited", "0", "0"])?,
            Mode::ResumeLimited {
                budget: ArchiveBudget { parts: 0, bytes: 0 },
                max_gets: None,
                routes: None,
            }
        );
        assert_eq!(
            parse_mode_from(["--resume-limited", "0", "65536"])?,
            Mode::ResumeLimited {
                budget: ArchiveBudget {
                    parts: 0,
                    bytes: 65_536,
                },
                max_gets: None,
                routes: None,
            }
        );
        assert_eq!(
            parse_mode_from(["--resume-limited", "16", "0"])?,
            Mode::ResumeLimited {
                budget: ArchiveBudget {
                    parts: 16,
                    bytes: 0,
                },
                max_gets: None,
                routes: None,
            }
        );
        let max_rows = MAX_LIMITED_ROWS.to_string();
        let max_bytes = MAX_LIMITED_BYTES.to_string();
        assert_eq!(
            parse_mode_from(["--resume-limited", max_rows.as_str(), max_bytes.as_str()])?,
            Mode::ResumeLimited {
                budget: ArchiveBudget {
                    parts: MAX_LIMITED_ROWS,
                    bytes: MAX_LIMITED_BYTES,
                },
                max_gets: None,
                routes: None,
            }
        );

        let over_rows = (MAX_LIMITED_ROWS + 1).to_string();
        let over_bytes = (MAX_LIMITED_BYTES + 1).to_string();
        let invalid_cases: &[&[&str]] = &[
            &["--unknown"],
            &["--progress", "extra"],
            &["--resume", "extra"],
            &["--resume-limited"],
            &["--resume-limited", "10"],
            &["--resume-limited", "10", "100", "extra"],
            &["--resume-limited=10", "100"],
            &["--resume-limited", "-1", "100"],
            &["--resume-limited", "10", "-1"],
            &["--resume-limited", "+10", "100"],
            &["--resume-limited", "10", "+100"],
            &["--resume-limited", "abc", "100"],
            &["--resume-limited", "10", "xyz"],
            &["--resume-limited", "", "100"],
            &["--resume-limited", "10", ""],
            &["--resume-limited", "1_0", "100"],
            &["--resume-limited", "0x10", "100"],
            &["--resume-limited", over_rows.as_str(), "100"],
            &["--resume-limited", "10", over_bytes.as_str()],
            &["--resume-limited", "99999999999999999999999999999", "0"],
            &["--resume-limited", "0", "99999999999999999999999999999"],
        ];
        for &args in invalid_cases {
            assert!(
                parse_mode_from(args.iter().copied()).is_err(),
                "expected invalid CLI args to be rejected: {args:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn resume_limited_zero_budget_variants_exit_bounded_with_zero_gets() -> Result<()> {
        let cases = [
            (
                ArchiveBudget { parts: 0, bytes: 0 },
                true,
                true,
                "rows_and_bytes_exhausted",
            ),
            (
                ArchiveBudget {
                    parts: 0,
                    bytes: MAX_PART_BYTES,
                },
                true,
                false,
                "rows_exhausted",
            ),
            (
                ArchiveBudget {
                    parts: 32,
                    bytes: 0,
                },
                false,
                true,
                "bytes_exhausted",
            ),
        ];
        for (budget, expect_rows, expect_bytes, expect_reason) in cases {
            let store = tempfile::tempdir()?;
            let objects = tempfile::tempdir()?;
            let stage1 = run_stage1_archive(store.path(), objects.path())?;
            let report =
                run_reopened_limited(store.path(), objects.path(), stage1, budget, None, None)?;

            assert_eq!(report.exit_reason, LimitedExitReason::BudgetExhausted);
            assert_eq!(report.stop_reason(), expect_reason);
            assert_eq!(report.rounds, 1);
            assert!(report.rescan.is_none());
            assert_eq!(report.archived_objects, 5);
            assert_eq!(report.retained_local_l1, 9);
            assert_eq!(report.recorded_parts_after_recovery, 0);
            assert_eq!(report.recorded_parts_final, 0);
            assert_eq!(report.recover_delta, ColdObjectStats::default());

            let p = &report.final_progress;
            assert!(!p.all_catalog_done);
            assert!(!p.is_complete);
            assert!(p.more);
            assert!(p.budget_exhausted);
            assert_eq!(p.rows_exhausted, expect_rows);
            assert_eq!(p.bytes_exhausted, expect_bytes);
            assert!(!p.gets_exhausted);
            assert_eq!(p.charged_gets, 0);
            assert_eq!(p.remaining_gets, None);
            assert_eq!(p.limit_gets, None);
            assert_eq!(p.wait_reason(), expect_reason);
            assert!(!p.has_failures);
            assert_eq!(p.verified, 0);
            assert_eq!(p.unconfirmed, 0);
            assert_eq!(p.used, ArchiveBudget::default());
            assert_eq!(p.remaining, budget);
            for route in &p.routes {
                assert_eq!(route.turns, 0);
                assert_eq!(route.charged_gets, 0);
                assert!(!route.catalog_done);
                assert!(route.pending);
                assert!(route.waiting_budget);
                assert!(!route.gets_exhausted);
                assert_eq!(route.wait_reason(), expect_reason);
                assert_eq!(route.min_needed_bytes, None);
            }
        }
        Ok(())
    }

    #[test]
    fn resume_limited_partial_rows_and_bytes_stop_without_entering_rescan() -> Result<()> {
        // Case 1: partial rows (10 rows, ample bytes) finishes ROUTE_B while ROUTE_A and ROUTE_C
        // remain waiting on row exhaustion without entering ordinary rescan.
        {
            let store = tempfile::tempdir()?;
            let objects = tempfile::tempdir()?;
            let stage1 = run_stage1_archive(store.path(), objects.path())?;
            let budget = ArchiveBudget {
                parts: 10,
                bytes: MAX_PART_BYTES,
            };
            let report =
                run_reopened_limited(store.path(), objects.path(), stage1, budget, None, None)?;

            assert_eq!(report.exit_reason, LimitedExitReason::BudgetExhausted);
            assert_eq!(report.stop_reason(), "rows_exhausted");
            assert!(report.rescan.is_none());
            assert_eq!(report.archived_objects, 5);
            assert_eq!(report.retained_local_l1, 9);

            let p = &report.final_progress;
            assert!(!p.all_catalog_done);
            assert!(p.budget_exhausted);
            assert!(p.rows_exhausted);
            assert!(!p.bytes_exhausted);
            assert!(!p.gets_exhausted);
            assert_eq!(p.remaining_gets, None);
            assert_eq!(p.limit_gets, None);
            assert_eq!(p.wait_reason(), "rows_exhausted");
            assert!(!p.has_failures);
            assert_eq!(p.used.parts, 10);
            assert_eq!(p.remaining.parts, 0);
            assert!(p.verified > 0);
            assert_eq!(p.charged_gets, p.verified);
            assert_eq!(
                report.recover_delta.recovery_gets.attempts,
                p.verified as u64
            );
            assert_eq!(
                report.recover_delta.recovery_verified_bytes,
                p.verified_bytes as u64
            );
            assert_eq!(p.used.bytes, p.verified_bytes);

            let route_b = p
                .routes
                .iter()
                .find(|r| r.route == ROUTE_B)
                .ok_or("missing ROUTE_B progress")?;
            assert!(route_b.catalog_done);
            assert!(!route_b.waiting_budget);
            assert!(!route_b.gets_exhausted);
            assert_eq!(route_b.wait_reason(), "none");
            assert!(route_b.catalog_walk_clean);

            for pending_route in [ROUTE_A, ROUTE_C] {
                let slot = p
                    .routes
                    .iter()
                    .find(|r| r.route == pending_route)
                    .ok_or("missing pending route progress")?;
                assert!(!slot.catalog_done);
                assert!(slot.waiting_budget);
                assert!(slot.rows_exhausted);
                assert!(!slot.gets_exhausted);
                assert_eq!(slot.wait_reason(), "rows_exhausted");
            }
        }

        // Case 2: partial bytes with 1-byte shortfall on deferred parts (ample rows) verifies 2
        // receipts, records min_needed_bytes without treating deferrals as failures, and skips rescan.
        {
            let store = tempfile::tempdir()?;
            let objects = tempfile::tempdir()?;
            let stage1 = run_stage1_archive(store.path(), objects.path())?;
            let (base_budget, min_deferred_bytes) = initial_budget_for_stage1(&stage1.receipts)?;
            let budget = ArchiveBudget {
                parts: 32,
                bytes: base_budget.bytes,
            };
            let report =
                run_reopened_limited(store.path(), objects.path(), stage1, budget, None, None)?;

            assert_eq!(report.exit_reason, LimitedExitReason::BudgetExhausted);
            assert_eq!(report.stop_reason(), "bytes_exhausted");
            assert!(report.rescan.is_none());
            assert_eq!(report.archived_objects, 5);
            assert_eq!(report.retained_local_l1, 9);

            let p = &report.final_progress;
            assert!(!p.all_catalog_done);
            assert!(p.budget_exhausted);
            assert!(!p.rows_exhausted);
            assert!(p.bytes_exhausted);
            assert!(!p.gets_exhausted);
            assert_eq!(p.charged_gets, 2);
            assert_eq!(p.remaining_gets, None);
            assert_eq!(p.limit_gets, None);
            assert_eq!(p.wait_reason(), "bytes_exhausted");
            assert_eq!(p.min_needed_bytes, Some(min_deferred_bytes));
            assert_eq!(p.remaining.bytes, min_deferred_bytes - 1);
            assert!(!p.has_failures);
            assert_eq!(p.verified, 2);
            assert_eq!(p.unconfirmed, 0);
            assert_eq!(p.deferred, 3);
            assert_eq!(report.recover_delta.recovery_gets.attempts, 2);
            assert_eq!(report.recover_delta.recovery_gets.successes, 2);
            assert_eq!(
                report.recover_delta.recovery_verified_bytes,
                p.verified_bytes as u64
            );
            assert_eq!(p.used.bytes, p.verified_bytes);
            for route in &p.routes {
                assert!(!route.catalog_done);
                assert!(route.waiting_budget);
                assert!(route.bytes_exhausted);
                assert!(!route.rows_exhausted);
                assert!(!route.gets_exhausted);
                assert_eq!(route.wait_reason(), "bytes_exhausted");
                assert!(route.min_needed_bytes.is_some());
            }
        }

        // Case 3: tiny positive bytes (1 byte) defers every route with zero GETs and zero failures.
        {
            let store = tempfile::tempdir()?;
            let objects = tempfile::tempdir()?;
            let stage1 = run_stage1_archive(store.path(), objects.path())?;
            let budget = ArchiveBudget {
                parts: 16,
                bytes: 1,
            };
            let report =
                run_reopened_limited(store.path(), objects.path(), stage1, budget, None, None)?;

            assert_eq!(report.exit_reason, LimitedExitReason::BudgetExhausted);
            assert_eq!(report.stop_reason(), "bytes_exhausted");
            assert!(report.rescan.is_none());
            assert_eq!(report.archived_objects, 5);
            assert_eq!(report.recover_delta, ColdObjectStats::default());
            let p = &report.final_progress;
            assert!(!p.all_catalog_done);
            assert!(p.budget_exhausted);
            assert!(p.bytes_exhausted);
            assert!(!p.rows_exhausted);
            assert!(!p.gets_exhausted);
            assert_eq!(p.charged_gets, 0);
            assert_eq!(p.remaining_gets, None);
            assert!(!p.has_failures);
            assert_eq!(p.verified, 0);
            assert_eq!(p.used.bytes, 0);
            assert_eq!(p.remaining.bytes, 1);
            assert!(p.min_needed_bytes.is_some());
        }
        Ok(())
    }

    #[test]
    fn resume_limited_sufficient_budget_completes_and_catches_up_without_reupload() -> Result<()> {
        let store = tempfile::tempdir()?;
        let objects = tempfile::tempdir()?;
        let stage1 = run_stage1_archive(store.path(), objects.path())?;
        let stage1_bytes = stage1.archived_bytes;
        let budget = ArchiveBudget {
            parts: 32,
            bytes: MAX_PART_BYTES,
        };
        let report =
            run_reopened_limited(store.path(), objects.path(), stage1, budget, None, None)?;

        assert_eq!(report.exit_reason, LimitedExitReason::CatalogComplete);
        assert_eq!(report.stop_reason(), "catalog_complete");
        assert!(report.rescan.is_some());
        assert_eq!(report.recorded_parts_after_recovery, 5);
        assert_eq!(report.recorded_parts_final, 6);
        assert_eq!(report.archived_objects, 6);
        assert_eq!(report.retained_local_l1, 9);

        let p = &report.final_progress;
        assert!(p.all_catalog_done);
        assert!(p.is_complete);
        assert!(!p.more);
        assert!(!p.budget_exhausted);
        assert!(!p.rows_exhausted);
        assert!(!p.bytes_exhausted);
        assert!(!p.gets_exhausted);
        assert_eq!(p.charged_gets, 6);
        assert_eq!(p.remaining_gets, None);
        assert_eq!(p.limit_gets, None);
        assert_eq!(p.wait_reason(), "none");
        assert!(p.has_failures);
        assert!(!p.all_catalog_walks_clean);
        assert_eq!(p.verified, 5);
        assert_eq!(p.failed, 1);
        assert_eq!(p.stale, 0);
        assert_eq!(p.unconfirmed, 1);
        assert_eq!(p.used.parts, 15);
        assert_eq!(p.remaining.parts, 17);
        assert_eq!(p.verified_bytes as u64, stage1_bytes);
        assert!(p.used.bytes > p.verified_bytes);
        assert_eq!(report.recover_delta.recovery_gets.attempts, 6);
        assert_eq!(report.recover_delta.recovery_gets.successes, 5);
        assert_eq!(report.recover_delta.recovery_gets.io_failures, 1);
        assert_eq!(report.recover_delta.recovery_verified_bytes, stage1_bytes);

        for route in &p.routes {
            assert!(route.catalog_done);
            assert!(!route.waiting_budget);
            assert!(!route.gets_exhausted);
            assert_eq!(route.wait_reason(), "none");
            assert_eq!(route.charged_gets, 2);
            if route.route == ROUTE_C {
                assert_eq!(route.verified, 1);
                assert_eq!(route.failed, 1);
                assert_eq!(route.unconfirmed, 1);
                assert!(route.has_failures);
                assert!(!route.catalog_walk_clean);
            } else {
                assert_eq!(route.verified, 2);
                assert_eq!(route.unconfirmed, 0);
                assert!(!route.has_failures);
                assert!(route.catalog_walk_clean);
            }
        }
        Ok(())
    }
}
