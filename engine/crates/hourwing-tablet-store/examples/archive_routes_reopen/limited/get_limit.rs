// SPDX-License-Identifier: Apache-2.0

use super::{Result, MAX_LIMITED_ROWS};

pub(in super::super) const MAX_LIMITED_GETS: usize = MAX_LIMITED_ROWS;

pub(super) fn fmt_opt_gets(value: Option<usize>) -> String {
    match value {
        Some(gets) => gets.to_string(),
        None => "unlimited".to_string(),
    }
}

pub(super) fn expected_remaining_gets(
    max_gets: Option<usize>,
    charged_gets: usize,
) -> Result<Option<usize>> {
    match max_gets {
        Some(limit) => Ok(Some(limit.checked_sub(charged_gets).ok_or_else(|| {
            format!("charged GET slots {charged_gets} exceeded --max-gets limit {limit}")
        })?)),
        None => Ok(None),
    }
}

pub(super) fn wait_reason_label(
    pending: bool,
    route_failed: bool,
    rows_exhausted: bool,
    bytes_exhausted: bool,
    gets_exhausted: bool,
) -> &'static str {
    if route_failed {
        return "route_failed";
    }
    if !pending {
        return "none";
    }
    match (rows_exhausted, bytes_exhausted, gets_exhausted) {
        (true, true, true) => "rows_bytes_and_gets_exhausted",
        (true, true, false) => "rows_and_bytes_exhausted",
        (true, false, true) => "rows_and_gets_exhausted",
        (false, true, true) => "bytes_and_gets_exhausted",
        (true, false, false) => "rows_exhausted",
        (false, true, false) => "bytes_exhausted",
        (false, false, true) => "gets_exhausted",
        (false, false, false) => "runnable",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        limited::{
            drive_limited_recovery, run_reopened_limited, LimitedExitReason, MAX_LIMITED_BYTES,
        },
        open_pool, open_routes, open_tier, parse_mode_from, progress, resume,
        resume::initial_budget_for_stage1,
        run_default, run_stage1_archive, verify_reopened_committed_seqs, verify_retained_originals,
        Mode, DAY_MS, MAX_PART_BYTES, ROUTE_A, ROUTE_B, ROUTE_C,
    };
    use hourwing_tablet_store::l1_part::cold::{
        ArchiveBudget, ColdObjectRequests, ColdObjectStats,
    };
    use std::fs;

    #[test]
    fn parse_mode_accepts_optional_max_gets_and_rejects_bad_args() -> Result<()> {
        assert_eq!(
            parse_mode_from(["--resume-limited", "32", "1048576", "--max-gets", "0"])?,
            Mode::ResumeLimited {
                budget: ArchiveBudget {
                    parts: 32,
                    bytes: 1_048_576,
                },
                max_gets: Some(0),
                routes: None,
            }
        );
        let max_rows = MAX_LIMITED_ROWS.to_string();
        let max_bytes = MAX_LIMITED_BYTES.to_string();
        let max_gets = MAX_LIMITED_GETS.to_string();
        assert_eq!(
            parse_mode_from([
                "--resume-limited",
                max_rows.as_str(),
                max_bytes.as_str(),
                "--max-gets",
                max_gets.as_str(),
            ])?,
            Mode::ResumeLimited {
                budget: ArchiveBudget {
                    parts: MAX_LIMITED_ROWS,
                    bytes: MAX_LIMITED_BYTES,
                },
                max_gets: Some(MAX_LIMITED_GETS),
                routes: None,
            }
        );

        let over_gets = (MAX_LIMITED_GETS + 1).to_string();
        let usize_max = usize::MAX.to_string();
        let invalid_cases: &[&[&str]] = &[
            &["--max-gets", "5"],
            &["--progress", "--max-gets", "5"],
            &["--resume", "--max-gets", "5"],
            &["--progress", "--progress"],
            &["--resume", "--resume"],
            &["--resume-limited", "32", "1048576", "--max-gets"],
            &["--resume-limited", "32", "1048576", "--max-gets=5"],
            &["--resume-limited", "--max-gets", "5", "32", "1048576"],
            &["--resume-limited", "32", "--max-gets", "5", "1048576"],
            &[
                "--resume-limited",
                "32",
                "1048576",
                "--max-gets",
                "5",
                "extra",
            ],
            &[
                "--resume-limited",
                "32",
                "1048576",
                "--max-gets",
                "5",
                "--max-gets",
                "5",
            ],
            &[
                "--resume-limited",
                "32",
                "1048576",
                "--max-gets",
                "5",
                "--max-gets",
                "6",
            ],
            &[
                "--resume-limited",
                "32",
                "1048576",
                "--max-gets",
                "5",
                "--max-gets",
            ],
            &[
                "--resume-limited",
                "32",
                "1048576",
                "--resume-limited",
                "32",
                "1048576",
            ],
            &["--resume-limited", "32", "1048576", "--max-gets", "-1"],
            &["--resume-limited", "32", "1048576", "--max-gets", "+1"],
            &["--resume-limited", "32", "1048576", "--max-gets", ""],
            &["--resume-limited", "32", "1048576", "--max-gets", "abc"],
            &["--resume-limited", "32", "1048576", "--max-gets", "1_0"],
            &["--resume-limited", "32", "1048576", "--max-gets", "0x5"],
            &["--resume-limited", "32", "1048576", "--max-gets", " 5"],
            &["--resume-limited", "32", "1048576", "--max-gets", "5 "],
            &[
                "--resume-limited",
                "32",
                "1048576",
                "--max-gets",
                over_gets.as_str(),
            ],
            &[
                "--resume-limited",
                "32",
                "1048576",
                "--max-gets",
                usize_max.as_str(),
            ],
            &[
                "--resume-limited",
                "32",
                "1048576",
                "--max-gets",
                "99999999999999999999999999999",
            ],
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
    fn resume_limited_zero_max_gets_exits_bounded_with_zero_gets_and_zero_uploads() -> Result<()> {
        let cases = [
            (
                ArchiveBudget {
                    parts: 32,
                    bytes: MAX_PART_BYTES,
                },
                false,
                false,
                "gets_exhausted",
            ),
            (
                ArchiveBudget {
                    parts: 0,
                    bytes: MAX_PART_BYTES,
                },
                true,
                false,
                "rows_and_gets_exhausted",
            ),
            (
                ArchiveBudget {
                    parts: 32,
                    bytes: 0,
                },
                false,
                true,
                "bytes_and_gets_exhausted",
            ),
            (
                ArchiveBudget { parts: 0, bytes: 0 },
                true,
                true,
                "rows_bytes_and_gets_exhausted",
            ),
        ];

        for (budget, expect_rows, expect_bytes, expect_reason) in cases {
            let store = tempfile::tempdir()?;
            let objects = tempfile::tempdir()?;
            let stage1 = run_stage1_archive(store.path(), objects.path())?;
            let report =
                run_reopened_limited(store.path(), objects.path(), stage1, budget, Some(0), None)?;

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
            assert!(p.gets_exhausted);
            assert_eq!(p.wait_reason(), expect_reason);
            assert!(!p.has_failures);
            assert_eq!(p.charged_gets, 0);
            assert_eq!(p.remaining_gets, Some(0));
            assert_eq!(p.limit_gets, Some(0));
            assert_eq!(p.used, ArchiveBudget::default());
            assert_eq!(p.remaining, budget);
            for route in &p.routes {
                assert_eq!(route.turns, 0);
                assert_eq!(route.charged_gets, 0);
                assert!(!route.catalog_done);
                assert!(route.pending);
                assert!(route.waiting_budget);
                assert_eq!(route.rows_exhausted, expect_rows);
                assert_eq!(route.bytes_exhausted, expect_bytes);
                assert!(route.gets_exhausted);
                assert_eq!(route.wait_reason(), expect_reason);
            }
        }
        Ok(())
    }

    #[test]
    fn resume_limited_one_get_short_stops_before_rescan_without_uploading() -> Result<()> {
        let store = tempfile::tempdir()?;
        let objects = tempfile::tempdir()?;
        let stage1 = run_stage1_archive(store.path(), objects.path())?;
        let stage1_bytes = stage1.archived_bytes;
        let budget = ArchiveBudget {
            parts: 32,
            bytes: MAX_PART_BYTES,
        };
        let report =
            run_reopened_limited(store.path(), objects.path(), stage1, budget, Some(5), None)?;

        assert_eq!(report.exit_reason, LimitedExitReason::BudgetExhausted);
        assert_eq!(report.stop_reason(), "gets_exhausted");
        assert_eq!(report.rounds, 3);
        assert!(report.rescan.is_none());
        assert_eq!(report.archived_objects, 5);
        assert_eq!(report.retained_local_l1, 9);
        assert_eq!(report.recorded_parts_after_recovery, 5);
        assert_eq!(report.recorded_parts_final, 5);

        let p = &report.final_progress;
        assert!(!p.all_catalog_done);
        assert!(!p.is_complete);
        assert!(p.more);
        assert!(p.budget_exhausted);
        assert!(!p.rows_exhausted);
        assert!(!p.bytes_exhausted);
        assert!(p.gets_exhausted);
        assert_eq!(p.wait_reason(), "gets_exhausted");
        assert_eq!(p.min_needed_bytes, None);
        assert!(!p.has_failures);
        assert_eq!(p.verified, 5);
        assert_eq!(p.failed, 0);
        assert_eq!(p.stale, 0);
        assert_eq!(p.unconfirmed, 0);
        assert_eq!(p.used.parts, 7);
        assert_eq!(p.remaining.parts, 25);
        assert_eq!(p.charged_gets, 5);
        assert_eq!(p.remaining_gets, Some(0));
        assert_eq!(p.limit_gets, Some(5));
        assert_eq!(
            report.recover_delta.archive_puts,
            ColdObjectRequests::default()
        );
        assert_eq!(report.recover_delta.recovery_gets.attempts, 5);
        assert_eq!(report.recover_delta.recovery_gets.successes, 5);
        assert_eq!(report.recover_delta.recovery_gets.io_failures, 0);
        assert_eq!(report.recover_delta.recovery_verified_bytes, stage1_bytes);

        for route in &p.routes {
            assert!(!route.catalog_done);
            assert!(route.pending);
            assert!(route.waiting_budget);
            assert!(!route.rows_exhausted);
            assert!(!route.bytes_exhausted);
            assert!(route.gets_exhausted);
            assert_eq!(route.wait_reason(), "gets_exhausted");
            assert!(!route.has_failures);
            let expected_gets = if route.route == ROUTE_C { 1 } else { 2 };
            assert_eq!(route.charged_gets, expected_gets);
            assert_eq!(route.verified, expected_gets);
        }
        Ok(())
    }

    #[test]
    fn resume_limited_sufficient_max_gets_completes_and_rescan_is_not_get_capped() -> Result<()> {
        for (max_gets, expected_remaining) in [(6usize, 0usize), (8usize, 2usize)] {
            let store = tempfile::tempdir()?;
            let objects = tempfile::tempdir()?;
            let stage1 = run_stage1_archive(store.path(), objects.path())?;
            let stage1_bytes = stage1.archived_bytes;
            let budget = ArchiveBudget {
                parts: 32,
                bytes: MAX_PART_BYTES,
            };
            let report = run_reopened_limited(
                store.path(),
                objects.path(),
                stage1,
                budget,
                Some(max_gets),
                None,
            )?;

            assert_eq!(report.exit_reason, LimitedExitReason::CatalogComplete);
            assert_eq!(report.stop_reason(), "catalog_complete");
            assert_eq!(report.recorded_parts_after_recovery, 5);
            assert_eq!(report.recorded_parts_final, 6);
            assert_eq!(report.archived_objects, 6);
            assert_eq!(report.retained_local_l1, 9);

            let rescan = report
                .rescan
                .as_ref()
                .ok_or("expected ordinary rescan after complete recovery")?;
            assert_eq!(rescan.rescan_delta.archive_puts.attempts, 1);
            assert_eq!(rescan.rescan_delta.archive_gets.attempts, 1);
            assert_eq!(rescan.rescan_delta.recovery_gets.attempts, 0);
            assert_eq!(rescan.steady_delta, ColdObjectStats::default());

            let p = &report.final_progress;
            assert!(p.all_catalog_done);
            assert!(p.is_complete);
            assert!(!p.more);
            assert!(!p.budget_exhausted);
            assert!(!p.rows_exhausted);
            assert!(!p.bytes_exhausted);
            assert!(!p.gets_exhausted);
            assert_eq!(p.wait_reason(), "none");
            assert!(p.has_failures);
            assert!(!p.all_catalog_walks_clean);
            assert_eq!(p.verified, 5);
            assert_eq!(p.failed, 1);
            assert_eq!(p.unconfirmed, 1);
            assert_eq!(p.charged_gets, 6);
            assert_eq!(p.remaining_gets, Some(expected_remaining));
            assert_eq!(p.limit_gets, Some(max_gets));
            assert_eq!(report.recover_delta.recovery_gets.attempts, 6);
            assert_eq!(report.recover_delta.recovery_gets.successes, 5);
            assert_eq!(report.recover_delta.recovery_gets.io_failures, 1);
            assert_eq!(report.recover_delta.recovery_verified_bytes, stage1_bytes);

            for route in &p.routes {
                assert!(route.catalog_done);
                assert!(!route.waiting_budget);
                assert!(!route.gets_exhausted);
                assert_eq!(route.charged_gets, 2);
                if route.route == ROUTE_C {
                    assert_eq!(route.verified, 1);
                    assert_eq!(route.failed, 1);
                    assert!(route.has_failures);
                    assert!(!route.catalog_walk_clean);
                } else {
                    assert_eq!(route.verified, 2);
                    assert_eq!(route.failed, 0);
                    assert!(!route.has_failures);
                    assert!(route.catalog_walk_clean);
                }
            }
        }
        Ok(())
    }

    #[test]
    fn resume_limited_rows_or_bytes_exhaust_before_max_gets() -> Result<()> {
        // Case 1: row cap (10 rows) exhausts while 5 of 10 GET slots still remain.
        {
            let store = tempfile::tempdir()?;
            let objects = tempfile::tempdir()?;
            let stage1 = run_stage1_archive(store.path(), objects.path())?;
            let budget = ArchiveBudget {
                parts: 10,
                bytes: MAX_PART_BYTES,
            };
            let report =
                run_reopened_limited(store.path(), objects.path(), stage1, budget, Some(10), None)?;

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
            assert_eq!(p.wait_reason(), "rows_exhausted");
            assert!(!p.has_failures);
            assert_eq!(p.used.parts, 10);
            assert_eq!(p.remaining.parts, 0);
            assert_eq!(p.charged_gets, 5);
            assert_eq!(p.remaining_gets, Some(5));
            assert_eq!(p.limit_gets, Some(10));
            assert_eq!(report.recover_delta.recovery_gets.attempts, 5);

            let route_b = p
                .routes
                .iter()
                .find(|r| r.route == ROUTE_B)
                .ok_or("missing ROUTE_B progress")?;
            assert!(route_b.catalog_done);
            assert!(!route_b.waiting_budget);
            assert!(!route_b.gets_exhausted);
            assert_eq!(route_b.charged_gets, 2);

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

        // Case 2: byte cap exhausts on 1-byte shortfall while 8 of 10 GET slots still remain
        // (deferred parts do not consume GET slots and are not counted as failures).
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
                run_reopened_limited(store.path(), objects.path(), stage1, budget, Some(10), None)?;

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
            assert_eq!(p.wait_reason(), "bytes_exhausted");
            assert_eq!(p.min_needed_bytes, Some(min_deferred_bytes));
            assert!(!p.has_failures);
            assert_eq!(p.verified, 2);
            assert_eq!(p.deferred, 3);
            assert_eq!(p.charged_gets, 2);
            assert_eq!(p.remaining_gets, Some(8));
            assert_eq!(p.limit_gets, Some(10));
            assert_eq!(report.recover_delta.recovery_gets.attempts, 2);
            assert_eq!(report.recover_delta.recovery_gets.successes, 2);
            assert_eq!(report.recover_delta.recovery_gets.io_failures, 0);

            for route in &p.routes {
                assert!(!route.catalog_done);
                assert!(route.waiting_budget);
                assert!(route.bytes_exhausted);
                assert!(!route.rows_exhausted);
                assert!(!route.gets_exhausted);
                assert_eq!(route.wait_reason(), "bytes_exhausted");
            }
        }
        Ok(())
    }

    #[test]
    fn resume_limited_failed_get_consumes_slot_and_stops_walk() -> Result<()> {
        let store = tempfile::tempdir()?;
        let objects = tempfile::tempdir()?;
        let stage1 = run_stage1_archive(store.path(), objects.path())?;
        let (a10_object_name, a10_bytes) = stage1
            .receipts
            .get(&(ROUTE_A.0, ROUTE_A.1, 10 * DAY_MS))
            .cloned()
            .ok_or("missing stage 1 receipt for ROUTE_A 10d")?;
        // Remove the first real object on ROUTE_A so the very first recovery GET hits StorageIo.
        fs::remove_file(objects.path().join(a10_object_name))?;

        let pool = open_pool(store.path())?;
        verify_reopened_committed_seqs(&pool, stage1.saved_seqs)?;
        let tier = open_tier(objects.path())?;
        let mut driver = open_routes(&pool, &tier)?;
        let budget = ArchiveBudget {
            parts: 32,
            bytes: MAX_PART_BYTES,
        };
        let walk_run = drive_limited_recovery(&mut driver, &tier, budget, Some(1), None)?;

        assert_eq!(walk_run.exit_reason, LimitedExitReason::BudgetExhausted);
        assert_eq!(walk_run.rounds, 1);
        assert_eq!(driver.recorded_parts(), 0);
        assert_eq!(
            walk_run.stats_delta.archive_puts,
            ColdObjectRequests::default()
        );
        assert_eq!(walk_run.stats_delta.recovery_gets.attempts, 1);
        assert_eq!(walk_run.stats_delta.recovery_gets.successes, 0);
        assert_eq!(walk_run.stats_delta.recovery_gets.io_failures, 1);
        assert_eq!(walk_run.stats_delta.recovery_gets.verify_failures, 0);
        assert_eq!(walk_run.stats_delta.recovery_verified_bytes, 0);

        let p = &walk_run.final_progress;
        assert!(!p.all_catalog_done);
        assert!(!p.is_complete);
        assert!(p.more);
        assert!(p.budget_exhausted);
        assert!(!p.rows_exhausted);
        assert!(!p.bytes_exhausted);
        assert!(p.gets_exhausted);
        assert_eq!(p.wait_reason(), "gets_exhausted");
        assert!(p.has_failures);
        assert_eq!(p.verified, 0);
        assert_eq!(p.failed, 1);
        assert_eq!(p.stale, 0);
        assert_eq!(p.unconfirmed, 1);
        assert_eq!(p.used.parts, 1);
        assert_eq!(p.used.bytes, a10_bytes);
        assert_eq!(p.charged_gets, 1);
        assert_eq!(p.remaining_gets, Some(0));
        assert_eq!(p.limit_gets, Some(1));

        for route in &p.routes {
            assert!(!route.catalog_done);
            assert!(route.pending);
            assert!(route.waiting_budget);
            assert!(route.gets_exhausted);
            assert_eq!(route.wait_reason(), "gets_exhausted");
            if route.route == ROUTE_A {
                assert_eq!(route.turns, 1);
                assert_eq!(route.verified, 0);
                assert_eq!(route.failed, 1);
                assert_eq!(route.charged_gets, 1);
                assert!(route.has_failures);
            } else {
                assert_eq!(route.turns, 0);
                assert_eq!(route.verified, 0);
                assert_eq!(route.failed, 0);
                assert_eq!(route.charged_gets, 0);
                assert!(!route.has_failures);
            }
        }
        verify_retained_originals(store.path(), objects.path(), &pool, 4)?;
        Ok(())
    }

    #[test]
    fn old_modes_remain_compatible() -> Result<()> {
        run_default()?;
        progress::run()?;
        resume::run()?;
        Ok(())
    }
}
