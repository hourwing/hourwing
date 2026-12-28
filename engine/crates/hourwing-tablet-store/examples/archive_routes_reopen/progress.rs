// SPDX-License-Identifier: Apache-2.0

use super::{
    check_route_progress, committed_seqs, diff_object_stats, ensure, on_worker, open_pool,
    open_routes, open_tier, print_stage_stats, recover_route_paged, register_tablets, route_spec,
    seal_late_unarchived, seed_initial_parts, sub_u64, verify_reopened_committed_seqs,
    verify_retained_originals_and_objects, verify_route_recovery, verify_stage1_receipts,
    verify_stage1_stats, verify_stage2_recovery, verify_stage3_rescan, verify_stage4_steady,
    Result, RouteKey, RouteSpec, Routes, AUTHORIZED, EXPECTED_STAGE1_ARCHIVED,
    LATE_UNARCHIVED_PART, NOW_MS, ROUTE_RETENTIONS, ROUTE_SPECS, TIMEOUT, TURN_INTERVAL,
};
use hourwing_tablet_contract::SingleScopePartMeta;
use hourwing_tablet_store::{
    l1_part::cold::{
        ArchiveBudget, ArchiveEvent, ArchiveOutcome, ArchiveProgress, ArchiveRouteProgress,
        ArchiveStop, ArchivedPart, ColdObjectStats,
    },
    OnlineMaintenance,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Instant,
};

enum StopCondition<'a> {
    AfterQueued(usize),
    AllClean {
        min_rounds_before: Option<&'a BTreeMap<RouteKey, u64>>,
    },
}

struct ProgressRun {
    archived: Vec<(SingleScopePartMeta, ArchivedPart)>,
    last_queued_route: Option<RouteKey>,
    admissions_observed: usize,
    completions_while_not_clean: usize,
}

fn snapshot_route(
    stage: &str,
    progress: &ArchiveProgress,
    spec: RouteSpec,
) -> Result<ArchiveRouteProgress> {
    let (tablet, scope) = spec.route;
    progress
        .snapshot(tablet, scope)
        .ok_or_else(|| format!("{stage}: missing progress snapshot for {}", spec.name).into())
}

fn capture_snapshots(
    stage: &str,
    progress: &ArchiveProgress,
) -> Result<BTreeMap<RouteKey, ArchiveRouteProgress>> {
    let mut snapshots = BTreeMap::new();
    for spec in ROUTE_SPECS {
        let slot = snapshot_route(stage, progress, spec)?;
        snapshots.insert(spec.route, slot);
    }
    Ok(snapshots)
}

fn check_zero_progress(stage: &str, progress: &ArchiveProgress) -> Result<()> {
    for spec in ROUTE_SPECS {
        let slot = snapshot_route(stage, progress, spec)?;
        ensure(
            slot == ArchiveRouteProgress::default() && !slot.last_scan_clean(),
            format!(
                "{stage}: expected fresh zero progress for {}, got {slot:?}",
                spec.name
            ),
        )?;
    }
    Ok(())
}

fn drive_with_progress(
    stage: &str,
    driver: &mut Routes<'_>,
    progress: &ArchiveProgress,
    stop_when: StopCondition<'_>,
) -> Result<ProgressRun> {
    let stop = ArchiveStop::default();
    let deadline = Instant::now() + TIMEOUT;
    let mut timed_out = false;
    let mut callback_error: Option<String> = None;
    let mut archived = Vec::new();
    let mut total_queued = 0usize;
    let mut last_queued_route = None;
    let mut admissions_observed = 0usize;
    let mut completions_while_not_clean = 0usize;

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
                    let route = (turn.tablet_id, turn.scope_id);
                    if turn.deferred != 0 {
                        callback_error.get_or_insert_with(|| {
                            format!(
                                "{stage}: unexpected deferral on ({}, {}): deferred={}",
                                turn.tablet_id.0, turn.scope_id.0, turn.deferred
                            )
                        });
                        stop.request_stop();
                        return;
                    }
                    let round = match turn.result {
                        Ok(round) => {
                            if round.failed != 0 || round.too_large != 0 {
                                callback_error.get_or_insert_with(|| {
                                    format!(
                                        "{stage}: unexpected round failure on ({}, {}): {round:?}",
                                        turn.tablet_id.0, turn.scope_id.0
                                    )
                                });
                                stop.request_stop();
                                return;
                            }
                            round
                        }
                        Err(err) => {
                            callback_error.get_or_insert_with(|| {
                                format!(
                                    "{stage}: route error on ({}, {}): {err}",
                                    turn.tablet_id.0, turn.scope_id.0
                                )
                            });
                            stop.request_stop();
                            return;
                        }
                    };
                    if round.queued.parts != 0 {
                        let Some(slot) = progress.snapshot(turn.tablet_id, turn.scope_id) else {
                            callback_error.get_or_insert_with(|| {
                                format!(
                                    "{stage}: missing progress snapshot on admission for ({}, {})",
                                    turn.tablet_id.0, turn.scope_id.0
                                )
                            });
                            stop.request_stop();
                            return;
                        };
                        if slot.in_flight != round.queued || slot.last_scan_clean() {
                            callback_error.get_or_insert_with(|| {
                                format!(
                                    "{stage}: admission snapshot mismatch on ({}, {}): queued={:?} slot={slot:?}",
                                    turn.tablet_id.0, turn.scope_id.0, round.queued
                                )
                            });
                            stop.request_stop();
                            return;
                        }
                        admissions_observed += round.queued.parts;
                        total_queued += round.queued.parts;
                        last_queued_route = Some(route);
                    }
                    let should_stop = match &stop_when {
                        StopCondition::AfterQueued(target) => total_queued >= *target,
                        StopCondition::AllClean { min_rounds_before } => {
                            AUTHORIZED.iter().all(|&(tablet, scope)| {
                                progress.snapshot(tablet, scope).is_some_and(|slot| {
                                    let advanced = match min_rounds_before {
                                        Some(before) => before
                                            .get(&(tablet, scope))
                                            .is_some_and(|&prev| slot.totals.rounds > prev),
                                        None => true,
                                    };
                                    advanced && slot.last_scan_clean()
                                })
                            })
                        }
                    };
                    if should_stop {
                        stop.request_stop();
                    }
                }
                ArchiveEvent::Completion(done) => match done.outcome {
                    ArchiveOutcome::Archived(receipt) => {
                        let Some(slot) =
                            progress.snapshot(done.meta.tablet_id, done.meta.scope_id)
                        else {
                            callback_error.get_or_insert_with(|| {
                                format!(
                                    "{stage}: missing progress snapshot on completion for ({}, {})",
                                    done.meta.tablet_id.0, done.meta.scope_id.0
                                )
                            });
                            stop.request_stop();
                            return;
                        };
                        if slot.in_flight != ArchiveBudget::default() || slot.last_scan_clean() {
                            callback_error.get_or_insert_with(|| {
                                format!(
                                    "{stage}: completion snapshot should have in_flight=0 and last_scan_clean=false on ({}, {}): {slot:?}",
                                    done.meta.tablet_id.0, done.meta.scope_id.0
                                )
                            });
                            stop.request_stop();
                            return;
                        }
                        completions_while_not_clean += 1;
                        archived.push((done.meta, receipt));
                    }
                    other => {
                        callback_error.get_or_insert_with(|| {
                            format!(
                                "{stage}: unexpected completion for part {}: {other:?}",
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
    ensure(
        !timed_out,
        format!("{stage}: background archive driver timed out"),
    )?;
    if let Some(err) = callback_error {
        return Err(err.into());
    }
    ensure(
        driver.in_flight()? == ArchiveBudget::default(),
        format!("{stage}: archive driver still had in-flight jobs after drain"),
    )?;
    Ok(ProgressRun {
        archived,
        last_queued_route,
        admissions_observed,
        completions_while_not_clean,
    })
}

pub(super) fn run() -> Result<()> {
    let store = tempfile::tempdir()?;
    let objects = tempfile::tempdir()?;

    // Stage 1: multi-tablet per-route retention archive subscribed with ArchiveProgress.
    // First stop right after the 5th admission to verify stop-drain zeroes in_flight without
    // equating drain to last_scan_clean(), then finish the clean scan with zero object I/O
    // before sealing one late expired part on ROUTE_C after stop closes admission.
    let (stage1_receipts, stage1_bytes, saved_seqs) = {
        let pool = open_pool(store.path())?;
        register_tablets(&pool)?;
        let mut maintenance = OnlineMaintenance::default();
        seed_initial_parts(&pool, &mut maintenance)?;

        let tier = open_tier(objects.path())?;
        let mut driver = open_routes(&pool, &tier)?;
        let stage1_progress = ArchiveProgress::new(&AUTHORIZED);
        check_zero_progress("stage1_initial", &stage1_progress)?;

        let stop_drain_run = drive_with_progress(
            "stage1_archive_stop_drain",
            &mut driver,
            &stage1_progress,
            StopCondition::AfterQueued(EXPECTED_STAGE1_ARCHIVED),
        )?;
        let stage1_stats = tier.object_stats().ok_or("missing stage 1 object stats")?;
        let last_queued_route = stop_drain_run
            .last_queued_route
            .ok_or("stage1_archive_stop_drain: missing last_queued_route")?;
        let last_queued_spec = route_spec(last_queued_route)?;
        ensure(
            stop_drain_run.admissions_observed == EXPECTED_STAGE1_ARCHIVED
                && stop_drain_run.completions_while_not_clean == EXPECTED_STAGE1_ARCHIVED,
            format!(
                "stage1_archive_stop_drain: expected {EXPECTED_STAGE1_ARCHIVED} admissions and not-clean completions, got admissions={} completions_while_not_clean={}",
                stop_drain_run.admissions_observed, stop_drain_run.completions_while_not_clean,
            ),
        )?;
        let (receipts, stage1_route_bytes, archived_bytes) =
            verify_stage1_receipts(stop_drain_run.archived, driver.recorded_parts())?;
        verify_stage1_stats(stage1_stats, archived_bytes)?;

        let stage1_stop_snapshots =
            capture_snapshots("stage1_archive_stop_drain", &stage1_progress)?;
        let mut all_clean_after_stop_drain = true;
        for spec in ROUTE_SPECS {
            let slot = *stage1_stop_snapshots
                .get(&spec.route)
                .ok_or_else(|| format!("missing stop-drain snapshot for {}", spec.name))?;
            let expected_verified = spec.expected_stage1_archived as u64;
            let expected_bytes = stage1_route_bytes
                .get(&spec.route)
                .copied()
                .ok_or_else(|| format!("missing archived bytes for {}", spec.name))?;
            ensure(
                expected_bytes > 0
                    && slot.in_flight == ArchiveBudget::default()
                    && slot.totals.rounds >= expected_verified
                    && slot.totals.queued == expected_verified
                    && slot.totals.queued_bytes == expected_bytes
                    && slot.totals.verified == expected_verified
                    && slot.totals.verified_bytes == expected_bytes
                    && slot.totals.stale == 0
                    && slot.totals.completion_failures == 0
                    && slot.totals.route_failures == 0
                    && slot.totals.probe_failures == 0
                    && slot.totals.deferred == 0
                    && slot.totals.too_large == 0,
                format!(
                    "stage1_archive_stop_drain: unexpected progress for {}: {slot:?}",
                    spec.name
                ),
            )?;
            all_clean_after_stop_drain &= slot.last_scan_clean();
            println!(
                "progress_route stage=archive_stop_drain route={} tablet={} scope={} retention_ms={} process_in_flight={}/{}B last_scan_clean={} process_rounds={} process_busy={} process_queued={}/{}B process_verified={}/{}B stale={} completion_err={} route_err={} probe_err={} deferred={} too_large={}",
                spec.name,
                spec.route.0 .0,
                spec.route.1 .0,
                spec.retention_ms,
                slot.in_flight.parts,
                slot.in_flight.bytes,
                slot.last_scan_clean(),
                slot.totals.rounds,
                slot.totals.busy_rounds,
                slot.totals.queued,
                slot.totals.queued_bytes,
                slot.totals.verified,
                slot.totals.verified_bytes,
                slot.totals.stale,
                slot.totals.completion_failures,
                slot.totals.route_failures,
                slot.totals.probe_failures,
                slot.totals.deferred,
                slot.totals.too_large,
            );
        }
        let last_queued_slot = *stage1_stop_snapshots
            .get(&last_queued_route)
            .ok_or("missing snapshot for last_queued_route")?;
        ensure(
            !last_queued_slot.last_scan_clean() && !all_clean_after_stop_drain,
            format!(
                "stage1_archive_stop_drain: expected last_queued_route {} to remain not clean after stop-drain: {last_queued_slot:?}",
                last_queued_spec.name
            ),
        )?;
        println!(
            "stop_drain_check driver_in_flight=0/0B all_routes_clean={all_clean_after_stop_drain} last_queued_route={} last_queued_clean={} completions_while_not_clean={}",
            last_queued_spec.name,
            last_queued_slot.last_scan_clean(),
            stop_drain_run.completions_while_not_clean,
        );
        print_stage_stats("archive_stop_drain", stage1_stats);

        // Resume on the same driver and ArchiveProgress to observe clean scans with zero object I/O.
        let clean_run = drive_with_progress(
            "stage1_archive_clean_scan",
            &mut driver,
            &stage1_progress,
            StopCondition::AllClean {
                min_rounds_before: None,
            },
        )?;
        let stage1_after_clean = tier
            .object_stats()
            .ok_or("missing post-clean stage 1 object stats")?;
        let clean_delta = diff_object_stats(stage1_stats, stage1_after_clean)?;
        ensure(
            clean_run.archived.is_empty()
                && clean_run.admissions_observed == 0
                && clean_run.completions_while_not_clean == 0
                && clean_run.last_queued_route.is_none()
                && clean_delta == ColdObjectStats::default()
                && driver.recorded_parts() == EXPECTED_STAGE1_ARCHIVED,
            format!(
                "stage1_archive_clean_scan: unexpected work during clean pass: archived={} delta={clean_delta:?}",
                clean_run.archived.len(),
            ),
        )?;
        for spec in ROUTE_SPECS {
            check_route_progress(
                "stage1_archive_clean_scan",
                &stage1_progress,
                spec,
                spec.expected_stage1_archived as u64,
            )?;
            let before = *stage1_stop_snapshots
                .get(&spec.route)
                .ok_or_else(|| format!("missing prior stop-drain snapshot for {}", spec.name))?;
            let after = snapshot_route("stage1_archive_clean_scan", &stage1_progress, spec)?;
            let expected_bytes = stage1_route_bytes
                .get(&spec.route)
                .copied()
                .ok_or_else(|| format!("missing archived bytes for {}", spec.name))?;
            let stage_rounds = sub_u64(
                "stage1_clean_scan.rounds",
                after.totals.rounds,
                before.totals.rounds,
            )?;
            ensure(
                after.totals.queued_bytes == expected_bytes
                    && after.totals.verified_bytes == expected_bytes
                    && (before.last_scan_clean() || stage_rounds > 0),
                format!(
                    "stage1_archive_clean_scan: unexpected post-clean snapshot for {}: before={before:?} after={after:?}",
                    spec.name
                ),
            )?;
            println!(
                "progress_route stage=archive_clean_scan route={} tablet={} scope={} process_in_flight={}/{}B last_scan_clean={} stage_rounds={stage_rounds} stage_queued=0/0B stage_verified=0/0B process_rounds={} process_queued={}/{}B process_verified={}/{}B",
                spec.name,
                spec.route.0 .0,
                spec.route.1 .0,
                after.in_flight.parts,
                after.in_flight.bytes,
                after.last_scan_clean(),
                after.totals.rounds,
                after.totals.queued,
                after.totals.queued_bytes,
                after.totals.verified,
                after.totals.verified_bytes,
            );
        }
        print_stage_stats("archive_clean_scan", clean_delta);
        drop(driver);

        // Seal one expired part on ROUTE_C after stop/drain closes admission.
        let (late_spec, late_ts, late_seq) = seal_late_unarchived(&pool, &mut maintenance)?;
        println!(
            "post_drain_unarchived route={} tablet={} scope={} ts_ms={late_ts} seq={late_seq} objects_on_disk=5 prior_clean_scan_invalidated=true",
            late_spec.name, late_spec.route.0 .0, late_spec.route.1 .0
        );

        let saved_seqs = committed_seqs(&pool)?;
        (receipts, archived_bytes, saved_seqs)
    };

    // Stage 2: reopen the same on-disk pool and object store with a fresh incremental session
    // and a fresh current-process ArchiveProgress. Run paged recovery via recheck_page and
    // verify recovered receipts and unconfirmed parts stay separate from process-local progress.
    let pool = open_pool(store.path())?;
    verify_reopened_committed_seqs(&pool, saved_seqs)?;
    let tier = open_tier(objects.path())?;
    let mut driver = open_routes(&pool, &tier)?;
    ensure(
        driver.recorded_parts() == 0 && driver.in_flight()? == ArchiveBudget::default(),
        "fresh reopened session unexpectedly started with recorded or in-flight parts",
    )?;
    let reopened_progress = ArchiveProgress::new(&AUTHORIZED);
    check_zero_progress("stage2_reopen_before_recovery", &reopened_progress)?;

    let before_recover = tier.object_stats().ok_or("missing pre-recovery stats")?;
    let mut recovered_part_ids = BTreeSet::new();
    let mut unconfirmed_part_ids = BTreeSet::new();
    let mut recovered_by_route: BTreeMap<RouteKey, (usize, u64)> = BTreeMap::new();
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
        let slot = snapshot_route("stage2_reopen_recover", &reopened_progress, spec)?;
        ensure(
            slot == ArchiveRouteProgress::default() && !slot.last_scan_clean(),
            format!(
                "stage2_reopen_recover: recheck_page unexpectedly mutated ArchiveProgress for {}: {slot:?}",
                spec.name
            ),
        )?;
        let verified_bytes = recovery.verified_bytes();
        recovered_by_route.insert(spec.route, (recovery.recovered.len(), verified_bytes));
        println!(
            "progress_route stage=reopen_recover route={} tablet={} scope={} retention_ms={} process_in_flight={}/{}B last_scan_clean={} process_rounds={} process_queued={}/{}B process_verified={}/{}B pages={} examined={} recovered_receipts={} recovered_bytes={verified_bytes} unconfirmed={} (failed={} stale={}) charged_bytes={}",
            spec.name,
            spec.route.0 .0,
            spec.route.1 .0,
            spec.retention_ms,
            slot.in_flight.parts,
            slot.in_flight.bytes,
            slot.last_scan_clean(),
            slot.totals.rounds,
            slot.totals.queued,
            slot.totals.queued_bytes,
            slot.totals.verified,
            slot.totals.verified_bytes,
            recovery.pages,
            recovery.examined,
            recovery.recovered.len(),
            recovery.unconfirmed(),
            recovery.failed.len(),
            recovery.stale.len(),
            recovery.charged_bytes,
        );
    }

    ensure(
        driver.in_flight()? == ArchiveBudget::default(),
        "stage2_reopen_recover: unexpected in-flight jobs after recheck_page",
    )?;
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
    println!(
        "reopen_check driver_in_flight=0/0B driver_recorded_parts={} process_verified_total=0 recovered_receipts_total={} unconfirmed_total={}",
        driver.recorded_parts(),
        recovered_part_ids.len(),
        unconfirmed_part_ids.len(),
    );
    print_stage_stats("reopen_recover", recover_delta);

    // Stage 3: post-recovery background rescan subscribed to the reopened process's ArchiveProgress.
    // All 5 recovered receipts incur zero re-uploads; only the 1 unconfirmed ROUTE_C part uploads.
    let stage2_rounds: BTreeMap<RouteKey, u64> =
        ROUTE_SPECS.iter().map(|spec| (spec.route, 0)).collect();
    let rescan_run = drive_with_progress(
        "stage3_rescan_after_recovery",
        &mut driver,
        &reopened_progress,
        StopCondition::AllClean {
            min_rounds_before: Some(&stage2_rounds),
        },
    )?;
    let after_rescan = tier.object_stats().ok_or("missing stage 3 stats")?;
    let rescan_delta = diff_object_stats(after_recover, after_rescan)?;
    ensure(
        rescan_run.admissions_observed == 1
            && rescan_run.completions_while_not_clean == 1
            && rescan_run.last_queued_route == Some(LATE_UNARCHIVED_PART.0),
        format!(
            "stage3_rescan_after_recovery: unexpected admission/completion counts: admissions={} completions_while_not_clean={} last_queued={:?}",
            rescan_run.admissions_observed,
            rescan_run.completions_while_not_clean,
            rescan_run.last_queued_route,
        ),
    )?;
    let (late_part_id, late_bytes) = verify_stage3_rescan(
        &rescan_run.archived,
        &recovered_part_ids,
        &unconfirmed_part_ids,
        driver.recorded_parts(),
        rescan_delta,
    )?;
    let stage3_snapshots = capture_snapshots("stage3_rescan_after_recovery", &reopened_progress)?;
    for spec in ROUTE_SPECS {
        check_route_progress(
            "stage3_rescan_after_recovery",
            &reopened_progress,
            spec,
            spec.expected_unconfirmed as u64,
        )?;
        let slot = *stage3_snapshots
            .get(&spec.route)
            .ok_or_else(|| format!("missing stage 3 snapshot for {}", spec.name))?;
        let expected_bytes = if spec.route == LATE_UNARCHIVED_PART.0 {
            late_bytes
        } else {
            0
        };
        let min_rounds = if spec.expected_unconfirmed > 0 { 2 } else { 1 };
        ensure(
            slot.totals.queued_bytes == expected_bytes
                && slot.totals.verified_bytes == expected_bytes
                && slot.totals.rounds >= min_rounds,
            format!(
                "stage3_rescan_after_recovery: unexpected route progress for {}: {slot:?}",
                spec.name
            ),
        )?;
        let (recovered_count, recovered_bytes) = recovered_by_route
            .get(&spec.route)
            .copied()
            .ok_or_else(|| format!("missing recovered count for {}", spec.name))?;
        println!(
            "progress_route stage=rescan_after_recovery route={} tablet={} scope={} process_in_flight={}/{}B last_scan_clean={} process_rounds={} process_busy={} process_queued={}/{}B process_verified={}/{}B recovered_receipts={recovered_count} recovered_bytes={recovered_bytes} recovered_reuploaded=0 unconfirmed_remaining=0",
            spec.name,
            spec.route.0 .0,
            spec.route.1 .0,
            slot.in_flight.parts,
            slot.in_flight.bytes,
            slot.last_scan_clean(),
            slot.totals.rounds,
            slot.totals.busy_rounds,
            slot.totals.queued,
            slot.totals.queued_bytes,
            slot.totals.verified,
            slot.totals.verified_bytes,
        );
    }
    print_stage_stats("rescan_after_recovery", rescan_delta);
    println!(
        "rescan_verification driver_in_flight=0/0B recovered_reuploaded=0 unconfirmed_uploaded=1 uploaded_part_id={late_part_id} recorded_parts={} process_verified_total=1 recovered_receipts_total={}",
        driver.recorded_parts(),
        recovered_part_ids.len(),
    );

    // Stage 4: steady-state rescan on the same reopened-process ArchiveProgress confirms every
    // route completes another clean scan with zero queued, zero verified, zero PUT, and zero GET.
    let stage3_rounds: BTreeMap<RouteKey, u64> = stage3_snapshots
        .iter()
        .map(|(&route, slot)| (route, slot.totals.rounds))
        .collect();
    let steady_run = drive_with_progress(
        "stage4_steady_rescan",
        &mut driver,
        &reopened_progress,
        StopCondition::AllClean {
            min_rounds_before: Some(&stage3_rounds),
        },
    )?;
    let after_steady = tier.object_stats().ok_or("missing stage 4 stats")?;
    let steady_delta = diff_object_stats(after_rescan, after_steady)?;
    ensure(
        steady_run.admissions_observed == 0
            && steady_run.completions_while_not_clean == 0
            && steady_run.last_queued_route.is_none(),
        format!(
            "stage4_steady_rescan: unexpected steady-state admissions/completions: admissions={} completions={}",
            steady_run.admissions_observed, steady_run.completions_while_not_clean,
        ),
    )?;
    verify_stage4_steady(
        steady_run.archived.len(),
        driver.recorded_parts(),
        steady_delta,
    )?;
    for spec in ROUTE_SPECS {
        check_route_progress(
            "stage4_steady_rescan",
            &reopened_progress,
            spec,
            spec.expected_unconfirmed as u64,
        )?;
        let before = *stage3_snapshots
            .get(&spec.route)
            .ok_or_else(|| format!("missing stage 3 snapshot for {}", spec.name))?;
        let after = snapshot_route("stage4_steady_rescan", &reopened_progress, spec)?;
        let stage_rounds = sub_u64(
            "stage4_steady_rescan.rounds",
            after.totals.rounds,
            before.totals.rounds,
        )?;
        ensure(
            stage_rounds >= 1
                && after.totals.queued == before.totals.queued
                && after.totals.queued_bytes == before.totals.queued_bytes
                && after.totals.verified == before.totals.verified
                && after.totals.verified_bytes == before.totals.verified_bytes,
            format!(
                "stage4_steady_rescan: unexpected steady-state progress delta for {}: before={before:?} after={after:?}",
                spec.name
            ),
        )?;
        let (recovered_count, recovered_bytes) = recovered_by_route
            .get(&spec.route)
            .copied()
            .ok_or_else(|| format!("missing recovered count for {}", spec.name))?;
        println!(
            "progress_route stage=rescan_steady_zero_reupload route={} tablet={} scope={} process_in_flight={}/{}B last_scan_clean={} stage_rounds={stage_rounds} stage_queued=0/0B stage_verified=0/0B process_rounds={} process_queued={}/{}B process_verified={}/{}B recovered_receipts={recovered_count} recovered_bytes={recovered_bytes} unconfirmed_remaining=0",
            spec.name,
            spec.route.0 .0,
            spec.route.1 .0,
            after.in_flight.parts,
            after.in_flight.bytes,
            after.last_scan_clean(),
            after.totals.rounds,
            after.totals.queued,
            after.totals.queued_bytes,
            after.totals.verified,
            after.totals.verified_bytes,
        );
    }
    print_stage_stats("rescan_steady_zero_reupload", steady_delta);

    let (retained_local_l1, object_count) =
        verify_retained_originals_and_objects(store.path(), objects.path(), &pool)?;
    println!(
        "verified mode=progress tablets=2 routes=3 retained_local_l1={retained_local_l1} archived_objects={object_count} hot_controls=3 recovered_receipts={} post_reopen_archived=1 recovered_reuploaded=0 driver_in_flight=0/0B",
        recovered_part_ids.len(),
    );
    println!(
        "note process_counters=ArchiveProgress counts cumulative background events in the current process only; resetting to 0 after reopen (and excluding manual recheck_page recovery) is not data loss—receipts are recovered via recheck_page and all local L1 originals remain intact on disk."
    );
    println!(
        "note stop_drain_vs_clean=stop.request_stop() draining in_flight to 0 does not equal last_scan_clean() or archive completion; completions leave last_scan_clean=false until a subsequent clean scan, and later seals (such as the late ROUTE_C part) invalidate earlier clean scans."
    );
    println!(
        "note scope=local RealFs and DirectoryObjects PUT/GET counts and client body bytes only; no polling service, sleep-based progress guessing, network, remote object store, or local L1 reclamation."
    );
    Ok(())
}
