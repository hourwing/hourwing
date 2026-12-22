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


if __name__ == "__main__":
    unittest.main()
