#!/usr/bin/env python3
"""Unit tests for churn-governance.py independent GovernanceLedger and comparator."""
import importlib.util
from pathlib import Path
import unittest

HERE = Path(__file__).resolve().parent
SPEC = importlib.util.spec_from_file_location("churn_governance", HERE / "churn-governance.py")
cg = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(cg)


class GovernanceLedgerTest(unittest.TestCase):
    def test_ledger_deduplicates_refreshes_and_separates_changing_from_static_labels(self):
        ledger = cg.GovernanceLedger()
        rows_1 = [
            ({"__name__": "req_total", "env": "prod", "pod": f"p-{i}"}, 1000, 1.0)
            for i in range(5)
        ]
        self.assertEqual(ledger.record("acme:pay", rows_1), 5)
        # Re-scraping existing series must not add new series.
        rows_refresh = [
            ({"__name__": "req_total", "env": "prod", "pod": f"p-{i}"}, 1015, 2.0)
            for i in range(5)
        ]
        self.assertEqual(ledger.record("acme:pay", rows_refresh), 0)
        rows_2 = [
            ({"__name__": "qps", "env": "prod", "shard": f"s-{i}"}, 1000, 1.0)
            for i in range(3)
        ]
        self.assertEqual(ledger.record("beta:search", rows_2), 3)

        exp = ledger.expected_counts()
        self.assertEqual(exp["total"], 8)
        self.assertEqual(exp["by_tenant"], {"acme": 5, "beta": 3})
        self.assertEqual(exp["by_product"], {"acme:pay": 5, "beta:search": 3})
        self.assertEqual(exp["by_metric"], {("acme:pay", "req_total"): 5, ("beta:search", "qps"): 3})
        self.assertEqual(exp["by_label"], {"env": 8, "pod": 5, "shard": 3})
        self.assertEqual(exp["changing_labels"], ["pod", "shard"])
        self.assertEqual(exp["static_labels"], ["env"])

    def test_comparator_catches_count_drift_and_static_label_misattribution(self):
        expected = {
            "total": 8,
            "by_tenant": {"acme": 5, "beta": 3},
            "by_product": {"acme:pay": 5, "beta:search": 3},
            "by_metric": {("acme:pay", "req_total"): 5, ("beta:search", "qps"): 3},
            "by_label": {"env": 8, "pod": 5, "shard": 3},
            "changing_labels": ["pod", "shard"],
            "static_labels": ["env"],
        }
        good = {
            "totals": {"active_series": 8, "new_series_in_window": 8, "attributed_new_series": 8},
            "top_tenants": [
                {"tenant": "acme", "active_series": 5, "new_series": 5},
                {"tenant": "beta", "active_series": 3, "new_series": 3},
            ],
            "top_products": [
                {"product": "acme:pay", "active_series": 5, "new_series": 5},
                {"product": "beta:search", "active_series": 3, "new_series": 3},
            ],
            "top_metrics": [
                {"product": "acme:pay", "metric": "req_total", "active_series": 5, "new_series": 5},
                {"product": "beta:search", "metric": "qps", "active_series": 3, "new_series": 3},
            ],
            "top_labels": [
                {"label": "env", "active_series": 8, "new_series": 8},
                {"label": "pod", "active_series": 5, "new_series": 5},
                {"label": "shard", "active_series": 3, "new_series": 3},
            ],
            "churn_attribution": {
                "by_label": [{"label": "pod"}, {"label": "shard"}],
            },
        }
        self.assertEqual(cg.compare_against_ledger(good, expected), [])

        bad = {
            **good,
            "churn_attribution": {"by_label": [{"label": "pod"}, {"label": "env"}]},
        }
        errs = cg.compare_against_ledger(bad, expected)
        self.assertTrue(any("static label 'env'" in e for e in errs), errs)

    def test_w8_s12_comparator_rejects_partial_response_and_incomplete_coverage(self):
        expected = {
            "total": 8,
            "by_tenant": {"acme": 5, "beta": 3},
            "by_product": {"acme:pay": 5, "beta:search": 3},
            "by_metric": {("acme:pay", "req_total"): 5, ("beta:search", "qps"): 3},
            "by_label": {"env": 8, "pod": 5, "shard": 3},
            "changing_labels": ["pod", "shard"],
            "static_labels": ["env"],
        }
        partial_resp = {
            "partial": True,
            "totals": {"active_series": 8, "new_series_in_window": 8, "attributed_new_series": 8},
            "top_tenants": [
                {"tenant": "acme", "active_series": 5, "new_series": 5},
                {"tenant": "beta", "active_series": 3, "new_series": 3},
            ],
            "top_products": [
                {"product": "acme:pay", "active_series": 5, "new_series": 5},
                {"product": "beta:search", "active_series": 3, "new_series": 3},
            ],
            "top_metrics": [
                {"product": "acme:pay", "metric": "req_total", "active_series": 5, "new_series": 5},
                {"product": "beta:search", "metric": "qps", "active_series": 3, "new_series": 3},
            ],
            "top_labels": [
                {"label": "env", "active_series": 8, "new_series": 8},
                {"label": "pod", "active_series": 5, "new_series": 5},
                {"label": "shard", "active_series": 3, "new_series": 3},
            ],
            "churn_attribution": {
                "by_label": [{"label": "pod"}, {"label": "shard"}],
            },
        }
        errs = cg.compare_against_ledger(partial_resp, expected)
        self.assertTrue(
            any("partial" in e for e in errs),
            f"compare_against_ledger must reject partial=True responses: {errs}",
        )

    def test_w8_s12_b2_abba_schedule_and_paired_t_ci_verdict_rules(self):
        # 1. ABBA/BAAB schedule requires even >= 2 and balances OFF->ON and ON->OFF across blocks.
        with self.assertRaises(ValueError):
            cg.build_abba_schedule(3)
        sched = cg.build_abba_schedule(16, seed=7)
        self.assertEqual(len(sched), 16)
        self.assertEqual(sum(1 for x in sched if x["order"] == ("off", "on")), 8)
        self.assertEqual(sum(1 for x in sched if x["order"] == ("on", "off")), 8)
        self.assertEqual(len(cg.EVALUATION_UNITS), 4)
        self.assertEqual(len(cg.MULTI_TENANT_ROUTES), 32)

        # 2. Strict B2 verdict: median <= 3%, width < 3%, upper <= 3% -> pass.
        tight_pass = [0.6 + (i % 4 - 1.5) * 0.4 for i in range(16)]
        v_pass = cg.evaluate_paired_verdict(tight_pass, bonferroni_units=4)
        self.assertTrue(v_pass["passed"], v_pass)
        self.assertEqual(v_pass["verdict"], "pass")
        self.assertLess(v_pass["ci95_width_pct"], 3.0)
        self.assertLessEqual(v_pass["ci95_high_pct"], 3.0)
        self.assertIn("block_level", v_pass)
        self.assertIn("bonferroni", v_pass)

        # 3. Wide CI (>= 3 pp) even with low median MUST be inconclusive (not pass!).
        wide_noisy = [0.5 + (6.0 if i % 2 == 0 else -6.0) for i in range(16)]
        v_wide = cg.evaluate_paired_verdict(wide_noisy)
        self.assertFalse(v_wide["passed"], v_wide)
        self.assertEqual(v_wide["verdict"], "inconclusive")

        # 4. Narrow CI whose upper bound crosses 3.0% (even if median <= 3.0%) MUST NOT pass!
        upper_cross = [2.9 + (0.4 if i % 2 == 0 else -0.4) for i in range(16)]
        v_cross = cg.evaluate_paired_verdict(upper_cross)
        self.assertLessEqual(v_cross["median_drop_pct"], 3.0)
        self.assertGreater(v_cross["ci95_high_pct"], 3.0)
        self.assertFalse(v_cross["passed"], v_cross)
        self.assertEqual(v_cross["verdict"], "inconclusive")

        # 5. Entire CI above 3.0% -> fail_regression.
        regressed = [4.2 + (0.2 if i % 2 == 0 else -0.2) for i in range(16)]
        v_reg = cg.evaluate_paired_verdict(regressed)
        self.assertFalse(v_reg["passed"], v_reg)
        self.assertEqual(v_reg["verdict"], "fail_regression")

    def test_w8_s12_b2_pilot_aa_reanchor_quota_bounds_and_no_429_throughput(self):
        # 1. Pilot 3+3 A/A noise check flags sd > 2.5% for longer warmup/measure segments.
        quiet = [(250_000.0, 251_000.0), (252_000.0, 250_500.0), (249_500.0, 250_000.0)]
        p_ok = cg.evaluate_aa_pilot(quiet, quiet)
        self.assertTrue(p_ok["noise_ok"])
        self.assertEqual(p_ok["recommended_warmup_seconds"], 60)
        noisy = [(250_000.0, 230_000.0), (250_000.0, 265_000.0), (250_000.0, 240_000.0)]
        p_noisy = cg.evaluate_aa_pilot(noisy, quiet)
        self.assertFalse(p_noisy["noise_ok"])
        self.assertEqual(p_noisy["recommended_warmup_seconds"], 120)
        self.assertEqual(p_noisy["recommended_measure_seconds"], 300)

        # 2. Per-segment timestamp re-anchoring validates zero backfill & zero future samples.
        now_ms = 1_800_000_000_000
        start = cg.compute_reanchored_start_ms(now_ms, total_rounds=100, step_ms=15_000)
        chk = cg.validate_zero_backfill_and_future(start, 100, 15_000, now_ms)
        self.assertEqual(chk, {"backfill_rounds": 0, "future_rounds": 0})
        with self.assertRaises(ValueError):
            cg.validate_zero_backfill_and_future(now_ms - 8_000_000, 10, 15_000, now_ms)

        # 3. Generous perf quota bounds scale with tablets and ban 429s in perf segments.
        bounds = cg.compute_perf_quota_bounds(unique_series_upper_bound=500_000, tablets=16)
        self.assertGreaterEqual(bounds["max_active_series"], 500_000 * 16)
        self.assertGreaterEqual(bounds["new_series_burst"], bounds["max_active_series"] * 2)
        cg.validate_perf_replay_no_rejects({"acked_samples": 1000, "status_counts": {"204": 5}})
        with self.assertRaises(RuntimeError):
            cg.validate_perf_replay_no_rejects({"acked_samples": 1000, "status_counts": {"204": 4, "429": 1}})

    def test_w8_s12_independent_exact_window_attribution_oracle(self):
        # Baseline: 12 le x 5 path on pod-old -> 60 series; new window replaces pod with pod-new (60 series)
        # + 10 pure recombination series from existing baseline values.
        baseline = [
            ("acme:pay", {"__name__": "http_dur", "le": f"0.{le}", "path": f"/p{p}", "pod": "pod-old", "env": "prod"})
            for le in range(12)
            for p in range(5)
        ] + [
            ("acme:pay", {"__name__": "http_dur", "le": "0.0", "path": "/p0", "pod": "pod-existing-2", "env": "prod"})
        ]
        created = [
            ("acme:pay", {"__name__": "http_dur", "le": f"0.{le}", "path": f"/p{p}", "pod": "pod-new", "env": "prod"})
            for le in range(12)
            for p in range(5)
        ] + [
            ("acme:pay", {"__name__": "http_dur", "le": f"0.{le}", "path": "/p1", "pod": "pod-existing-2", "env": "prod"})
            for le in range(1, 11)
        ]
        out = cg.GovernanceLedger.attribute_exact_window(baseline, created)
        self.assertEqual(out["pure_churn_total"], 60)
        self.assertEqual(out["recombination_new_series"], 10)
        self.assertEqual(out["pure_churn_by_label"], {"pod": 60})

    def test_w8d_multi_route_spec_reanchor_and_route_ack_validation(self):
        import types

        fake_args = types.SimpleNamespace(warmup_rounds=40, steady_rounds=180, churn_rounds=120)
        spec = cg._unit_spec("multi_tenant_8x4_20k_20pct", fake_args)
        self.assertEqual(len(spec["routes"]), 32)
        self.assertEqual(spec["targets"], 32)
        self.assertEqual(spec["targets"] * (spec["gauges"] + spec["counters"]) * spec["spm"], 20_000)
        self.assertEqual(spec["batch"], 625)

        # Target offset must be accounted for in re-anchoring so target 31 is never in the future.
        now_ms = 1_800_000_000_000
        start_ms = cg.compute_reanchored_start_ms(now_ms, total_rounds=160, step_ms=5_000, targets=32)
        chk = cg.validate_zero_backfill_and_future(start_ms, 160, 5_000, now_ms, targets=32)
        self.assertEqual(chk, {"backfill_rounds": 0, "future_rounds": 0})
        last_ts = start_ms + 159 * 5_000 + 31 * (5_000 // 32)
        self.assertLessEqual(last_ts, now_ms)

        # Missing or zero-sample route MUST fail route_acks validation.
        urls = [f"http://127.0.0.1:9201/r/{r}/api/v1/write" for r in spec["routes"]]
        good_acks = {u: {"requests_ok": 120, "acked_samples": 625 * 120} for u in urls}
        cg.validate_route_acks({"route_acks": good_acks}, urls, 625 * 120)
        bad_acks = dict(good_acks)
        bad_acks[urls[-1]] = {"requests_ok": 0, "acked_samples": 0}
        with self.assertRaisesRegex(RuntimeError, "ack mismatch"):
            cg.validate_route_acks({"route_acks": bad_acks}, urls, 625 * 120)
        missing_acks = dict(good_acks)
        del missing_acks[urls[-1]]
        with self.assertRaisesRegex(RuntimeError, "missing routes"):
            cg.validate_route_acks({"route_acks": missing_acks}, urls, 625 * 120)

    def test_w8_response_consistency_catches_cross_minute_partition_mismatch(self):
        # Complete v2 response where summary dropped an expiring bucket on one node while
        # cut-anchored attribution retained it -> MUST fail with conservation mismatch.
        broken = {
            "status": "success",
            "data": {
                "enabled": True,
                "partial": False,
                "generated_at_ms": 1_800_000_060_120,
                "coverage": {
                    "as_of_ms": 1_800_000_059_000,
                    "bucket_start_ms": 1_799_999_940_000,
                    "history_complete": True,
                    "baseline_complete": True,
                    "window_complete": False,
                },
                "totals": {
                    "active_series": 50,
                    "new_series_in_window": 14,
                    "attributed_new_series": 20,
                    "pure_churn_attributed_new_series": 20,
                    "initial_new_series": 0,
                    "recombination_new_series": 0,
                    "incomplete_new_series": 0,
                    "overflow_active_series": 0,
                },
                "top_products": [{"product": "t1:p1", "new_series": 14}],
            },
        }
        errs = cg.validate_cardinality_response_consistency(broken)
        self.assertTrue(any("conservation mismatch" in e for e in errs), errs)
        self.assertTrue(any("attributed_new_series=20 > new_series_in_window=14" in e for e in errs), errs)

        # Forward skew where summary counted an extra bucket beyond cut-anchored attribution -> MUST also fail.
        overcounted = {
            "enabled": True,
            "partial": False,
            "generated_at_ms": 1_800_000_060_050,
            "coverage": {
                "as_of_ms": 1_800_000_059_000,
                "bucket_start_ms": 1_799_999_940_000,
                "history_complete": True,
                "baseline_complete": True,
            },
            "totals": {
                "active_series": 50,
                "new_series_in_window": 25,
                "attributed_new_series": 20,
                "pure_churn_attributed_new_series": 20,
                "initial_new_series": 0,
                "recombination_new_series": 0,
                "incomplete_new_series": 0,
                "overflow_active_series": 0,
            },
        }
        errs_over = cg.validate_cardinality_response_consistency(overcounted)
        self.assertTrue(any("conservation mismatch" in e for e in errs_over), errs_over)

    def test_w8_response_consistency_allows_valid_edge_cases_and_compat_payloads(self):
        # 1. Valid complete v2 response with recombination, single-label-only initial metric
        #    (attributed < initial), truncated Top-N (shares < 100%), multi-label overlap
        #    (sum(top_labels) > total), HLL distinct estimates, AND cross-minute generated_at_ms
        #    after a fixed engine aligns summary and attribution to cut_ms -> MUST pass.
        valid_complex = {
            "enabled": True,
            "partial": False,
            "generated_at_ms": 1_800_000_060_010,
            "coverage": {
                "as_of_ms": 1_800_000_059_000,
                "bucket_start_ms": 1_799_999_940_000,
                "history_complete": True,
                "baseline_complete": True,
                "window_complete": False,
            },
            "totals": {
                "active_series": 120,
                "new_series_in_window": 25,
                "attributed_new_series": 18,
                "pure_churn_attributed_new_series": 15,
                "initial_new_series": 7,
                "recombination_new_series": 3,
                "incomplete_new_series": 0,
                "overflow_active_series": 0,
            },
            "top_tenants": [{"tenant": "t1", "new_series": 18}],  # truncated (< 25)
            "top_labels": [
                {"label": "env", "new_series": 25, "distinct_new_values": 1},
                {"label": "pod", "new_series": 20, "distinct_new_values": 54},  # overlap + HLL
            ],
            "churn_attribution": {
                "by_label": [
                    {"label": "zone", "attributed_new_series": 5, "new_series_with_label": 2, "churn_share_pct": 20.0}
                ],
            },
        }
        self.assertEqual(cg.validate_cardinality_response_consistency(valid_complex), [])

        # 2. history_gap / baseline_incomplete, partial=True, overflow>0, disabled, and legacy/compat
        #    payloads without v2 partition keys MUST NOT false-positive.
        for skip_case in (
            {**valid_complex, "enabled": False, "totals": {**valid_complex["totals"], "new_series_in_window": 0}},
            {**valid_complex, "partial": True, "totals": {**valid_complex["totals"], "new_series_in_window": 1}},
            {**valid_complex, "coverage": {**valid_complex["coverage"], "baseline_complete": False}, "totals": {**valid_complex["totals"], "new_series_in_window": 1}},
            {**valid_complex, "totals": {**valid_complex["totals"], "overflow_active_series": 4, "new_series_in_window": 1}},
            {"enabled": True, "partial": False, "totals": {"active_series": 8, "new_series_in_window": 8}},
        ):
            self.assertEqual(cg.validate_cardinality_response_consistency(skip_case), [], skip_case)


if __name__ == "__main__":
    unittest.main()
