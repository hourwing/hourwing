// SPDX-License-Identifier: Apache-2.0

use super::WalkProgressView;
use crate::{ensure, ReceiptMap, Result, RouteKey, RouteSpec, AUTHORIZED, ROUTE_SPECS, USAGE};
use hourwing_tablet_contract::{ScopeId, TabletId};
use hourwing_tablet_store::l1_part::cold::{ColdObjectRequests, ColdObjectStats};
use std::collections::BTreeSet;

fn parse_canonical_u64(raw: &str, field: &str, token: &str) -> Result<u64> {
    if raw.is_empty()
        || !raw.bytes().all(|b| b.is_ascii_digit())
        || (raw.len() > 1 && raw.starts_with('0'))
    {
        return Err(format!(
            "invalid {field} '{raw}' in route '{token}': expected a canonical unsigned base-10 integer; {USAGE}"
        )
        .into());
    }
    raw.parse::<u64>().map_err(|_| {
        format!("invalid {field} '{raw}' in route '{token}': exceeds u64 range; {USAGE}").into()
    })
}

fn parse_canonical_u32(raw: &str, field: &str, token: &str) -> Result<u32> {
    if raw.is_empty()
        || !raw.bytes().all(|b| b.is_ascii_digit())
        || (raw.len() > 1 && raw.starts_with('0'))
    {
        return Err(format!(
            "invalid {field} '{raw}' in route '{token}': expected a canonical unsigned base-10 integer; {USAGE}"
        )
        .into());
    }
    raw.parse::<u32>().map_err(|_| {
        format!("invalid {field} '{raw}' in route '{token}': exceeds u32 range; {USAGE}").into()
    })
}

pub(in super::super) fn parse_routes_arg(raw: Option<&str>) -> Result<Vec<RouteKey>> {
    let raw = raw.ok_or_else(|| format!("missing ROUTES; {USAGE}"))?;
    if raw.is_empty() {
        return Err(format!(
            "invalid ROUTES '': expected comma-separated <TABLET>:<SCOPE> pairs; {USAGE}"
        )
        .into());
    }

    let mut routes = Vec::new();
    let mut seen = BTreeSet::new();
    for token in raw.split(',') {
        if token.is_empty() {
            return Err(format!(
                "invalid ROUTES '{raw}': empty route entry; expected comma-separated <TABLET>:<SCOPE> pairs; {USAGE}"
            )
            .into());
        }
        let Some((tablet_raw, scope_raw)) = token.split_once(':') else {
            return Err(format!(
                "invalid route '{token}' in ROUTES '{raw}': expected <TABLET>:<SCOPE>; {USAGE}"
            )
            .into());
        };
        if scope_raw.contains(':') {
            return Err(format!(
                "invalid route '{token}' in ROUTES '{raw}': expected a single ':' separating <TABLET>:<SCOPE>; {USAGE}"
            )
            .into());
        }
        let tablet = TabletId(parse_canonical_u64(tablet_raw, "tablet_id", token)?);
        let scope = ScopeId(parse_canonical_u32(scope_raw, "scope_id", token)?);
        let route = (tablet, scope);
        if !AUTHORIZED.contains(&route) {
            return Err(format!(
                "unregistered route {}:{} in ROUTES '{raw}': expected subset of {}; {USAGE}",
                tablet.0,
                scope.0,
                fmt_route_list(&AUTHORIZED),
            )
            .into());
        }
        if !seen.insert(route) {
            return Err(format!(
                "duplicate route {}:{} in ROUTES '{raw}'; {USAGE}",
                tablet.0, scope.0
            )
            .into());
        }
        routes.push(route);
    }

    Ok(routes)
}

pub(super) fn validate_selected_routes(selected: &[RouteKey]) -> Result<()> {
    ensure(
        !selected.is_empty(),
        "empty route selection: expected one or more distinct registered routes",
    )?;
    let mut seen = BTreeSet::new();
    for &route in selected {
        ensure(
            AUTHORIZED.contains(&route),
            format!(
                "unregistered route {}:{} in route selection",
                route.0 .0, route.1 .0
            ),
        )?;
        ensure(
            seen.insert(route),
            format!(
                "duplicate route {}:{} in route selection",
                route.0 .0, route.1 .0
            ),
        )?;
    }
    Ok(())
}

pub(super) fn partition_route_specs(
    selected: Option<&[RouteKey]>,
) -> Result<(Vec<RouteSpec>, Vec<RouteSpec>)> {
    let Some(selected) = selected else {
        return Ok((ROUTE_SPECS.to_vec(), Vec::new()));
    };
    validate_selected_routes(selected)?;
    let selected_set: BTreeSet<RouteKey> = selected.iter().copied().collect();
    let mut participating = Vec::with_capacity(selected.len());
    let mut unselected = Vec::with_capacity(ROUTE_SPECS.len().saturating_sub(selected.len()));
    for spec in ROUTE_SPECS {
        if selected_set.contains(&spec.route) {
            participating.push(spec);
        } else {
            unselected.push(spec);
        }
    }
    ensure(
        participating.len() == selected.len(),
        format!(
            "selected route count mismatch: requested {} matched {}",
            selected.len(),
            participating.len()
        ),
    )?;
    Ok((participating, unselected))
}

pub(super) fn fmt_route_list(routes: &[RouteKey]) -> String {
    if routes.is_empty() {
        return "none".to_string();
    }
    routes
        .iter()
        .map(|(tablet, scope)| format!("{}:{}", tablet.0, scope.0))
        .collect::<Vec<_>>()
        .join(",")
}

pub(super) fn verify_unselected_receipts_untouched(
    remaining_stage1: &ReceiptMap,
    unselected: &[RouteSpec],
) -> Result<()> {
    for spec in unselected {
        let count = remaining_stage1
            .keys()
            .filter(|&&(tablet, scope, _)| (tablet, scope) == spec.route)
            .count();
        ensure(
            count == spec.expected_stage1_archived,
            format!(
                "unselected route {} lost Stage 1 receipts during subset recovery: remaining={count} expected={}",
                spec.name, spec.expected_stage1_archived
            ),
        )?;
    }
    Ok(())
}

pub(super) fn verify_selected_stage2_complete(
    participating: &[RouteSpec],
    unselected: &[RouteSpec],
    remaining_stage1: &ReceiptMap,
    progress: &WalkProgressView,
    recorded_parts: usize,
    recover_delta: ColdObjectStats,
    expected_selected_bytes: u64,
) -> Result<()> {
    verify_unselected_receipts_untouched(remaining_stage1, unselected)?;
    let expected_unselected_receipts: usize = unselected
        .iter()
        .map(|spec| spec.expected_stage1_archived)
        .sum();
    let expected_recovered: usize = participating
        .iter()
        .map(|spec| spec.expected_recovered)
        .sum();
    let expected_unconfirmed: usize = participating
        .iter()
        .map(|spec| spec.expected_unconfirmed)
        .sum();
    let expected_gets = expected_recovered + expected_unconfirmed;
    let expect_failures = expected_unconfirmed > 0;

    ensure(
        remaining_stage1.len() == expected_unselected_receipts
            && progress.routes.len() == participating.len()
            && progress.verified == expected_recovered
            && progress.failed == expected_unconfirmed
            && progress.stale == 0
            && progress.unconfirmed == expected_unconfirmed
            && progress.charged_gets == expected_gets
            && progress.has_failures == expect_failures
            && progress.all_catalog_walks_clean != expect_failures
            && recorded_parts == expected_recovered,
        format!(
            "subset recovery accounting mismatch: remaining={} expected_unselected={} progress={progress:?} recorded={recorded_parts}",
            remaining_stage1.len(),
            expected_unselected_receipts,
        ),
    )?;

    for (slot, spec) in progress.routes.iter().zip(participating.iter()) {
        let route_expected_gets = spec.expected_recovered + spec.expected_unconfirmed;
        let route_expect_failures = spec.expected_unconfirmed > 0;
        ensure(
            slot.route == spec.route
                && slot.catalog_done
                && !slot.pending
                && !slot.waiting_budget
                && !slot.rows_exhausted
                && !slot.bytes_exhausted
                && !slot.gets_exhausted
                && !slot.route_failed
                && slot.verified == spec.expected_recovered
                && slot.failed == spec.expected_unconfirmed
                && slot.stale == 0
                && slot.unconfirmed == spec.expected_unconfirmed
                && slot.charged_gets == route_expected_gets
                && slot.has_failures == route_expect_failures
                && slot.catalog_walk_clean != route_expect_failures,
            format!("subset route progress mismatch for {}: {slot:?}", spec.name),
        )?;
    }

    ensure(
        recover_delta.archive_puts == ColdObjectRequests::default()
            && recover_delta.put_request_bytes == 0
            && recover_delta.acknowledged_put_bytes == 0
            && recover_delta.archive_gets == ColdObjectRequests::default()
            && recover_delta.archive_verified_bytes == 0
            && recover_delta.archive_receipts == 0
            && recover_delta.recovery_gets.attempts == expected_gets as u64
            && recover_delta.recovery_gets.successes == expected_recovered as u64
            && recover_delta.recovery_gets.io_failures == expected_unconfirmed as u64
            && recover_delta.recovery_gets.verify_failures == 0
            && recover_delta.recovery_receipts == expected_recovered as u64
            && recover_delta.recovery_verified_bytes == expected_selected_bytes,
        format!("unexpected subset recovery stats: {recover_delta:?}"),
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        limited::{
            self, drive_limited_recovery, run_reopened_limited, LimitedExitReason,
            UNREGISTERED_ROUTE,
        },
        open_pool, open_routes, open_tier, parse_mode_from, run_stage1_archive,
        verify_reopened_committed_seqs, verify_retained_originals, Mode, DAY_MS, MAX_PART_BYTES,
        NOW_MS, ROUTE_A, ROUTE_B, ROUTE_C, ROUTE_RETENTIONS,
    };
    use hourwing_tablet_contract::ContractError;
    use hourwing_tablet_store::l1_part::cold::ArchiveBudget;
    use std::fs;

    #[test]
    fn parse_mode_accepts_optional_routes_and_rejects_bad_args() -> Result<()> {
        assert_eq!(
            parse_mode_from(["--resume-limited", "32", "1048576", "--routes", "1:7"])?,
            Mode::ResumeLimited {
                budget: ArchiveBudget {
                    parts: 32,
                    bytes: 1_048_576,
                },
                max_gets: None,
                routes: Some(vec![ROUTE_A]),
            }
        );
        assert_eq!(
            parse_mode_from(["--resume-limited", "32", "1048576", "--routes", "2:7"])?,
            Mode::ResumeLimited {
                budget: ArchiveBudget {
                    parts: 32,
                    bytes: 1_048_576,
                },
                max_gets: None,
                routes: Some(vec![ROUTE_B]),
            }
        );
        assert_eq!(
            parse_mode_from(["--resume-limited", "32", "1048576", "--routes", "1:8"])?,
            Mode::ResumeLimited {
                budget: ArchiveBudget {
                    parts: 32,
                    bytes: 1_048_576,
                },
                max_gets: None,
                routes: Some(vec![ROUTE_C]),
            }
        );
        assert_eq!(
            parse_mode_from([
                "--resume-limited",
                "32",
                "1048576",
                "--max-gets",
                "4",
                "--routes",
                "1:8,2:7",
            ])?,
            Mode::ResumeLimited {
                budget: ArchiveBudget {
                    parts: 32,
                    bytes: 1_048_576,
                },
                max_gets: Some(4),
                routes: Some(vec![ROUTE_C, ROUTE_B]),
            }
        );
        assert_eq!(
            parse_mode_from([
                "--resume-limited",
                "32",
                "1048576",
                "--routes",
                "1:8,2:7,1:7",
                "--max-gets",
                "6",
            ])?,
            Mode::ResumeLimited {
                budget: ArchiveBudget {
                    parts: 32,
                    bytes: 1_048_576,
                },
                max_gets: Some(6),
                routes: Some(vec![ROUTE_C, ROUTE_B, ROUTE_A]),
            }
        );

        let invalid_cases: &[&[&str]] = &[
            // Wrong mode / position / missing value
            &["--routes", "1:7"],
            &["--progress", "--routes", "1:7"],
            &["--resume", "--routes", "1:7"],
            &["--resume-limited", "--routes", "1:7", "32", "1048576"],
            &["--resume-limited", "32", "--routes", "1:7", "1048576"],
            &["--resume-limited", "32", "1048576", "--routes"],
            &["--resume-limited", "32", "1048576", "--routes=1:7"],
            &[
                "--resume-limited",
                "32",
                "1048576",
                "--routes",
                "1:7",
                "extra",
            ],
            &[
                "--resume-limited",
                "32",
                "1048576",
                "--routes",
                "--max-gets",
                "2",
            ],
            // Empty entries
            &["--resume-limited", "32", "1048576", "--routes", ""],
            &["--resume-limited", "32", "1048576", "--routes", ","],
            &["--resume-limited", "32", "1048576", "--routes", "1:7,"],
            &["--resume-limited", "32", "1048576", "--routes", ",1:7"],
            &["--resume-limited", "32", "1048576", "--routes", "1:7,,2:7"],
            // Duplicate routes or duplicate --routes flag
            &["--resume-limited", "32", "1048576", "--routes", "1:7,1:7"],
            &[
                "--resume-limited",
                "32",
                "1048576",
                "--routes",
                "1:8,2:7,1:8",
            ],
            &[
                "--resume-limited",
                "32",
                "1048576",
                "--routes",
                "1:7",
                "--routes",
                "2:7",
            ],
            &[
                "--resume-limited",
                "32",
                "1048576",
                "--routes",
                "1:7",
                "--max-gets",
                "2",
                "--routes",
                "2:7",
            ],
            // Unregistered routes
            &["--resume-limited", "32", "1048576", "--routes", "2:8"],
            &["--resume-limited", "32", "1048576", "--routes", "1:7,2:8"],
            &["--resume-limited", "32", "1048576", "--routes", "3:7"],
            &["--resume-limited", "32", "1048576", "--routes", "1:9"],
            &["--resume-limited", "32", "1048576", "--routes", "7:1"],
            &["--resume-limited", "32", "1048576", "--routes", "0:0"],
            // Illegal formatting / non-canonical / overflow
            &["--resume-limited", "32", "1048576", "--routes", "t1_s7_10d"],
            &["--resume-limited", "32", "1048576", "--routes", "1"],
            &["--resume-limited", "32", "1048576", "--routes", "1:"],
            &["--resume-limited", "32", "1048576", "--routes", ":7"],
            &["--resume-limited", "32", "1048576", "--routes", ":"],
            &["--resume-limited", "32", "1048576", "--routes", "1:7:0"],
            &["--resume-limited", "32", "1048576", "--routes", "1::7"],
            &["--resume-limited", "32", "1048576", "--routes", "1/7"],
            &["--resume-limited", "32", "1048576", "--routes", " 1:7"],
            &["--resume-limited", "32", "1048576", "--routes", "1:7 "],
            &["--resume-limited", "32", "1048576", "--routes", "1: 7"],
            &["--resume-limited", "32", "1048576", "--routes", "1:7, 2:7"],
            &["--resume-limited", "32", "1048576", "--routes", "+1:7"],
            &["--resume-limited", "32", "1048576", "--routes", "-1:7"],
            &["--resume-limited", "32", "1048576", "--routes", "1:+7"],
            &["--resume-limited", "32", "1048576", "--routes", "1:-7"],
            &["--resume-limited", "32", "1048576", "--routes", "01:7"],
            &["--resume-limited", "32", "1048576", "--routes", "1:07"],
            &[
                "--resume-limited",
                "32",
                "1048576",
                "--routes",
                "18446744073709551616:7",
            ],
            &[
                "--resume-limited",
                "32",
                "1048576",
                "--routes",
                "1:4294967296",
            ],
        ];
        for &args in invalid_cases {
            assert!(
                parse_mode_from(args.iter().copied()).is_err(),
                "expected invalid --routes CLI args to be rejected: {args:?}"
            );
        }

        // Direct entry point also rejects empty/duplicate/unregistered selections before creating
        // tempdirs, opening storage, or printing output.
        let budget = ArchiveBudget {
            parts: 32,
            bytes: MAX_PART_BYTES,
        };
        for invalid in [
            Vec::new(),
            vec![ROUTE_A, ROUTE_A],
            vec![UNREGISTERED_ROUTE],
            vec![ROUTE_A, UNREGISTERED_ROUTE],
        ] {
            assert!(
                limited::run(budget, None, Some(invalid.clone())).is_err(),
                "expected limited::run to reject invalid selection before I/O: {invalid:?}"
            );
        }

        // Underlying #367 product entry rejects empty/duplicate/unregistered selections with 0 GETs.
        let store = tempfile::tempdir()?;
        let objects = tempfile::tempdir()?;
        let stage1 = run_stage1_archive(store.path(), objects.path())?;
        let pool = open_pool(store.path())?;
        verify_reopened_committed_seqs(&pool, stage1.saved_seqs)?;
        let tier = open_tier(objects.path())?;
        let mut driver = open_routes(&pool, &tier)?;
        let before = tier.object_stats().ok_or("missing object stats")?;
        for invalid in [
            &[][..],
            &[ROUTE_A, ROUTE_A],
            &[UNREGISTERED_ROUTE],
            &[ROUTE_B, UNREGISTERED_ROUTE],
        ] {
            let err = driver
                .start_recovery_subset_with_route_retention(NOW_MS, &ROUTE_RETENTIONS, invalid)
                .err()
                .ok_or(
                    "expected InvalidArgument from start_recovery_subset_with_route_retention",
                )?;
            assert!(matches!(err, ContractError::InvalidArgument(_)));
        }
        let after = tier.object_stats().ok_or("missing object stats")?;
        assert_eq!(before, after);
        assert_eq!(driver.recorded_parts(), 0);
        Ok(())
    }

    #[test]
    fn resume_limited_single_route_subset_completes_without_rescan_or_unselected_gets() -> Result<()>
    {
        let budget = ArchiveBudget {
            parts: 32,
            bytes: MAX_PART_BYTES,
        };
        let cases = [
            (ROUTE_A, 2usize, 6usize, 2usize, 0usize, true),
            (ROUTE_B, 1usize, 3usize, 2usize, 0usize, true),
            (ROUTE_C, 2usize, 6usize, 1usize, 1usize, false),
        ];

        for (route, expected_rounds, expected_rows, expected_verified, expected_failed, clean) in
            cases
        {
            let store = tempfile::tempdir()?;
            let objects = tempfile::tempdir()?;
            let stage1 = run_stage1_archive(store.path(), objects.path())?;
            let report = run_reopened_limited(
                store.path(),
                objects.path(),
                stage1,
                budget,
                None,
                Some(&[route]),
            )?;

            assert_eq!(report.exit_reason, LimitedExitReason::CatalogComplete);
            assert_eq!(report.stop_reason(), "catalog_complete");
            assert_eq!(report.rounds, expected_rounds);
            assert_eq!(report.selected_routes, Some(vec![route]));
            assert!(report.rescan.is_none());
            assert_eq!(report.archived_objects, 5);
            assert_eq!(report.retained_local_l1, 9);
            assert_eq!(report.recorded_parts_after_recovery, expected_verified);
            assert_eq!(report.recorded_parts_final, expected_verified);

            let p = &report.final_progress;
            assert!(p.all_catalog_done);
            assert!(p.is_complete);
            assert!(!p.more);
            assert!(!p.budget_exhausted);
            assert_eq!(p.wait_reason(), "none");
            assert_eq!(p.has_failures, !clean);
            assert_eq!(p.all_catalog_walks_clean, clean);
            assert_eq!(p.used.parts, expected_rows);
            assert_eq!(p.verified, expected_verified);
            assert_eq!(p.failed, expected_failed);
            assert_eq!(p.unconfirmed, expected_failed);
            assert_eq!(p.charged_gets, expected_verified + expected_failed);
            assert_eq!(p.remaining_gets, None);
            assert_eq!(p.routes.len(), 1);
            assert_eq!(p.routes[0].route, route);
            assert!(p.routes[0].catalog_done);
            assert_eq!(p.routes[0].charged_rows, expected_rows);
            assert_eq!(
                p.routes[0].charged_gets,
                expected_verified + expected_failed
            );
            assert_eq!(p.routes[0].catalog_walk_clean, clean);

            assert_eq!(
                report.recover_delta.archive_puts,
                ColdObjectRequests::default()
            );
            assert_eq!(
                report.recover_delta.recovery_gets.attempts,
                (expected_verified + expected_failed) as u64
            );
            assert_eq!(
                report.recover_delta.recovery_gets.successes,
                expected_verified as u64
            );
            assert_eq!(
                report.recover_delta.recovery_gets.io_failures,
                expected_failed as u64
            );
            assert_eq!(report.recover_delta.recovery_gets.verify_failures, 0);
        }
        Ok(())
    }

    #[test]
    fn resume_limited_out_of_order_subset_skips_corrupt_unselected_route_and_never_uploads(
    ) -> Result<()> {
        let store = tempfile::tempdir()?;
        let objects = tempfile::tempdir()?;
        let stage1 = run_stage1_archive(store.path(), objects.path())?;
        let (a10_object_name, _) = stage1
            .receipts
            .get(&(ROUTE_A.0, ROUTE_A.1, 10 * DAY_MS))
            .cloned()
            .ok_or("missing stage 1 receipt for ROUTE_A 10d")?;
        let a10_path = objects.path().join(a10_object_name);
        let mut corrupt = fs::read(&a10_path)?;
        corrupt[0] ^= 1;
        fs::write(&a10_path, &corrupt)?;
        let saved_seqs = stage1.saved_seqs;

        let budget = ArchiveBudget {
            parts: 32,
            bytes: MAX_PART_BYTES,
        };
        let selected = [ROUTE_C, ROUTE_B];
        let report = run_reopened_limited(
            store.path(),
            objects.path(),
            stage1,
            budget,
            Some(5),
            Some(&selected),
        )?;

        assert_eq!(report.exit_reason, LimitedExitReason::CatalogComplete);
        assert_eq!(report.stop_reason(), "catalog_complete");
        assert_eq!(report.rounds, 3);
        assert_eq!(report.selected_routes, Some(vec![ROUTE_C, ROUTE_B]));
        assert!(report.rescan.is_none());
        assert_eq!(report.archived_objects, 5);
        assert_eq!(report.retained_local_l1, 9);
        assert_eq!(report.recorded_parts_after_recovery, 3);
        assert_eq!(report.recorded_parts_final, 3);
        assert_eq!(fs::read(&a10_path)?, corrupt);

        let p = &report.final_progress;
        assert!(p.all_catalog_done);
        assert!(p.is_complete);
        assert!(!p.budget_exhausted);
        assert!(p.has_failures);
        assert!(!p.all_catalog_walks_clean);
        assert_eq!(p.used.parts, 9);
        assert_eq!(p.verified, 3);
        assert_eq!(p.failed, 1);
        assert_eq!(p.unconfirmed, 1);
        assert_eq!(p.charged_gets, 4);
        assert_eq!(p.remaining_gets, Some(1));
        assert_eq!(p.limit_gets, Some(5));
        assert_eq!(p.routes.len(), 2);
        // Out-of-order input [ROUTE_C, ROUTE_B] must be visited and reported in registration order.
        assert_eq!(p.routes[0].route, ROUTE_B);
        assert_eq!(p.routes[0].charged_rows, 3);
        assert_eq!(p.routes[0].charged_gets, 2);
        assert_eq!(p.routes[0].verified, 2);
        assert_eq!(p.routes[0].failed, 0);
        assert!(p.routes[0].catalog_walk_clean);
        assert_eq!(p.routes[1].route, ROUTE_C);
        assert_eq!(p.routes[1].charged_rows, 6);
        assert_eq!(p.routes[1].charged_gets, 2);
        assert_eq!(p.routes[1].verified, 1);
        assert_eq!(p.routes[1].failed, 1);
        assert!(!p.routes[1].catalog_walk_clean);

        assert_eq!(
            report.recover_delta.archive_puts,
            ColdObjectRequests::default()
        );
        assert_eq!(report.recover_delta.recovery_gets.attempts, 4);
        assert_eq!(report.recover_delta.recovery_gets.successes, 3);
        assert_eq!(report.recover_delta.recovery_gets.io_failures, 1);
        assert_eq!(report.recover_delta.recovery_gets.verify_failures, 0);

        // Control: probing the previously unselected ROUTE_A on the same corrupted object store
        // immediately detects the corruption, confirming ROUTE_A received zero GETs above.
        let pool = open_pool(store.path())?;
        verify_reopened_committed_seqs(&pool, saved_seqs)?;
        let tier = open_tier(objects.path())?;
        let mut driver = open_routes(&pool, &tier)?;
        let control = drive_limited_recovery(&mut driver, &tier, budget, None, Some(&[ROUTE_A]))?;
        assert_eq!(control.exit_reason, LimitedExitReason::CatalogComplete);
        assert_eq!(control.stats_delta.recovery_gets.attempts, 2);
        assert_eq!(control.stats_delta.recovery_gets.successes, 1);
        assert_eq!(control.stats_delta.recovery_gets.io_failures, 0);
        assert_eq!(control.stats_delta.recovery_gets.verify_failures, 1);
        assert_eq!(control.final_progress.verified, 1);
        assert_eq!(control.final_progress.failed, 1);
        let a_obs = control
            .observed
            .get(&ROUTE_A)
            .ok_or("missing ROUTE_A control observation")?;
        assert_eq!(a_obs.failed.len(), 1);
        assert!(matches!(a_obs.failed[0].1, ContractError::CorruptFormat(_)));
        verify_retained_originals(store.path(), objects.path(), &pool, 5)?;

        // Explicitly selecting all 3 routes via --routes still stays in selection mode (no rescan
        // or catch-up upload), contrasting with omitting --routes on the same 3-route pool.
        let clean_store = tempfile::tempdir()?;
        let clean_objects = tempfile::tempdir()?;
        let clean_stage1 = run_stage1_archive(clean_store.path(), clean_objects.path())?;
        let all_selected = run_reopened_limited(
            clean_store.path(),
            clean_objects.path(),
            clean_stage1,
            budget,
            None,
            Some(&[ROUTE_C, ROUTE_B, ROUTE_A]),
        )?;
        assert_eq!(all_selected.exit_reason, LimitedExitReason::CatalogComplete);
        assert!(all_selected.rescan.is_none());
        assert_eq!(all_selected.archived_objects, 5);
        assert_eq!(all_selected.retained_local_l1, 9);
        assert_eq!(all_selected.recorded_parts_after_recovery, 5);
        assert_eq!(all_selected.recorded_parts_final, 5);
        assert_eq!(
            all_selected.recover_delta.archive_puts,
            ColdObjectRequests::default()
        );
        assert_eq!(all_selected.recover_delta.recovery_gets.attempts, 6);
        assert_eq!(all_selected.final_progress.routes.len(), 3);
        assert_eq!(all_selected.final_progress.routes[0].route, ROUTE_A);
        assert_eq!(all_selected.final_progress.routes[1].route, ROUTE_B);
        assert_eq!(all_selected.final_progress.routes[2].route, ROUTE_C);
        Ok(())
    }

    #[test]
    fn resume_limited_subset_budget_exhaustion_stops_bounded_without_replenish_or_rescan(
    ) -> Result<()> {
        // Case 1: --max-gets exhaustion on out-of-order subset [ROUTE_C, ROUTE_B].
        {
            let store = tempfile::tempdir()?;
            let objects = tempfile::tempdir()?;
            let stage1 = run_stage1_archive(store.path(), objects.path())?;
            let budget = ArchiveBudget {
                parts: 32,
                bytes: MAX_PART_BYTES,
            };
            let report = run_reopened_limited(
                store.path(),
                objects.path(),
                stage1,
                budget,
                Some(2),
                Some(&[ROUTE_C, ROUTE_B]),
            )?;

            assert_eq!(report.exit_reason, LimitedExitReason::BudgetExhausted);
            assert_eq!(report.stop_reason(), "gets_exhausted");
            assert_eq!(report.rounds, 1);
            assert!(report.rescan.is_none());
            assert_eq!(report.archived_objects, 5);
            assert_eq!(report.retained_local_l1, 9);
            assert_eq!(report.recorded_parts_after_recovery, 2);
            assert_eq!(report.recorded_parts_final, 2);
            assert_eq!(
                report.recover_delta.archive_puts,
                ColdObjectRequests::default()
            );
            assert_eq!(report.recover_delta.recovery_gets.attempts, 2);
            assert_eq!(report.recover_delta.recovery_gets.successes, 2);

            let p = &report.final_progress;
            assert!(!p.all_catalog_done);
            assert!(p.budget_exhausted);
            assert!(!p.rows_exhausted);
            assert!(!p.bytes_exhausted);
            assert!(p.gets_exhausted);
            assert_eq!(p.charged_gets, 2);
            assert_eq!(p.remaining_gets, Some(0));
            assert_eq!(p.limit_gets, Some(2));
            assert_eq!(p.routes.len(), 2);
            assert_eq!(p.routes[0].route, ROUTE_B);
            assert_eq!(p.routes[0].turns, 1);
            assert_eq!(p.routes[0].verified, 2);
            assert_eq!(p.routes[0].charged_gets, 2);
            assert!(p.routes[0].gets_exhausted);
            assert_eq!(p.routes[1].route, ROUTE_C);
            assert_eq!(p.routes[1].turns, 0);
            assert_eq!(p.routes[1].verified, 0);
            assert_eq!(p.routes[1].charged_gets, 0);
            assert!(p.routes[1].gets_exhausted);
        }

        // Case 2: row exhaustion on shared-tablet single route [ROUTE_C] charges filtered
        // ROUTE_A rows to ROWS only, never to --max-gets.
        {
            let store = tempfile::tempdir()?;
            let objects = tempfile::tempdir()?;
            let stage1 = run_stage1_archive(store.path(), objects.path())?;
            let budget = ArchiveBudget {
                parts: 3,
                bytes: MAX_PART_BYTES,
            };
            let report = run_reopened_limited(
                store.path(),
                objects.path(),
                stage1,
                budget,
                Some(5),
                Some(&[ROUTE_C]),
            )?;

            assert_eq!(report.exit_reason, LimitedExitReason::BudgetExhausted);
            assert_eq!(report.stop_reason(), "rows_exhausted");
            assert_eq!(report.rounds, 1);
            assert!(report.rescan.is_none());
            assert_eq!(report.archived_objects, 5);
            assert_eq!(report.retained_local_l1, 9);
            assert_eq!(report.recorded_parts_final, 1);
            assert_eq!(report.recover_delta.recovery_gets.attempts, 1);
            assert_eq!(report.recover_delta.recovery_gets.successes, 1);

            let p = &report.final_progress;
            assert!(!p.all_catalog_done);
            assert!(p.budget_exhausted);
            assert!(p.rows_exhausted);
            assert!(!p.bytes_exhausted);
            assert!(!p.gets_exhausted);
            assert!(!p.has_failures);
            assert_eq!(p.used.parts, 3);
            assert_eq!(p.remaining.parts, 0);
            assert_eq!(p.charged_gets, 1);
            assert_eq!(p.remaining_gets, Some(4));
            assert_eq!(p.routes.len(), 1);
            assert_eq!(p.routes[0].route, ROUTE_C);
            assert_eq!(p.routes[0].wait_reason(), "rows_exhausted");
        }

        // Case 3: byte exhaustion (1-byte shortfall) on single route [ROUTE_A] defers without
        // consuming a GET slot or recording a failure.
        {
            let store = tempfile::tempdir()?;
            let objects = tempfile::tempdir()?;
            let stage1 = run_stage1_archive(store.path(), objects.path())?;
            let a10_bytes = stage1
                .receipts
                .get(&(ROUTE_A.0, ROUTE_A.1, 10 * DAY_MS))
                .ok_or("missing ROUTE_A 10d receipt")?
                .1;
            let a20_bytes = stage1
                .receipts
                .get(&(ROUTE_A.0, ROUTE_A.1, 20 * DAY_MS))
                .ok_or("missing ROUTE_A 20d receipt")?
                .1;
            let budget = ArchiveBudget {
                parts: 32,
                bytes: a10_bytes + a20_bytes - 1,
            };
            let report = run_reopened_limited(
                store.path(),
                objects.path(),
                stage1,
                budget,
                Some(5),
                Some(&[ROUTE_A]),
            )?;

            assert_eq!(report.exit_reason, LimitedExitReason::BudgetExhausted);
            assert_eq!(report.stop_reason(), "bytes_exhausted");
            assert_eq!(report.rounds, 1);
            assert!(report.rescan.is_none());
            assert_eq!(report.archived_objects, 5);
            assert_eq!(report.retained_local_l1, 9);
            assert_eq!(report.recorded_parts_final, 1);
            assert_eq!(report.recover_delta.recovery_gets.attempts, 1);
            assert_eq!(report.recover_delta.recovery_gets.successes, 1);

            let p = &report.final_progress;
            assert!(!p.all_catalog_done);
            assert!(p.budget_exhausted);
            assert!(!p.rows_exhausted);
            assert!(p.bytes_exhausted);
            assert!(!p.gets_exhausted);
            assert!(!p.has_failures);
            assert_eq!(p.verified, 1);
            assert_eq!(p.deferred, 1);
            assert_eq!(p.used.bytes, a10_bytes);
            assert_eq!(p.remaining.bytes, a20_bytes - 1);
            assert_eq!(p.min_needed_bytes, Some(a20_bytes));
            assert_eq!(p.charged_gets, 1);
            assert_eq!(p.remaining_gets, Some(4));
            assert_eq!(p.routes.len(), 1);
            assert_eq!(p.routes[0].route, ROUTE_A);
            assert_eq!(p.routes[0].wait_reason(), "bytes_exhausted");
        }

        // Case 4: zero GET cap on subset [ROUTE_C, ROUTE_B] exits with 0 GETs and 0 catalog work.
        {
            let store = tempfile::tempdir()?;
            let objects = tempfile::tempdir()?;
            let stage1 = run_stage1_archive(store.path(), objects.path())?;
            let budget = ArchiveBudget {
                parts: 32,
                bytes: MAX_PART_BYTES,
            };
            let report = run_reopened_limited(
                store.path(),
                objects.path(),
                stage1,
                budget,
                Some(0),
                Some(&[ROUTE_C, ROUTE_B]),
            )?;

            assert_eq!(report.exit_reason, LimitedExitReason::BudgetExhausted);
            assert_eq!(report.stop_reason(), "gets_exhausted");
            assert_eq!(report.rounds, 1);
            assert!(report.rescan.is_none());
            assert_eq!(report.archived_objects, 5);
            assert_eq!(report.retained_local_l1, 9);
            assert_eq!(report.recorded_parts_final, 0);
            assert_eq!(report.recover_delta, ColdObjectStats::default());

            let p = &report.final_progress;
            assert!(!p.all_catalog_done);
            assert!(p.budget_exhausted);
            assert!(p.gets_exhausted);
            assert_eq!(p.used, ArchiveBudget::default());
            assert_eq!(p.charged_gets, 0);
            assert_eq!(p.remaining_gets, Some(0));
            assert_eq!(p.routes.len(), 2);
            assert_eq!(p.routes[0].route, ROUTE_B);
            assert_eq!(p.routes[1].route, ROUTE_C);
            for route in &p.routes {
                assert_eq!(route.turns, 0);
                assert_eq!(route.charged_gets, 0);
                assert!(route.gets_exhausted);
            }
        }
        Ok(())
    }
}
