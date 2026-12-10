import json
import os
from pathlib import Path
import unittest

import experimental_diff as diff


EVIDENCE = Path(os.environ.get("HOURWING_PROMQL_TEST_EVIDENCE",
                               Path(__file__).resolve().parents[3] / ".hourwing"))
BASELINE = EVIDENCE / "promql-stable-20261126/verified-final/audit.json"
SOURCE = EVIDENCE / "promql-local-20261126/reference-go/prometheus-3.16.0"
FUNCTIONS = "promql-experimental-functions"


def passing(line, expr, flags=()):
    return {"file": "testdata/example.test", "line": line, "expr": expr, "status": "pass", "category": "pass",
            "stability": "experimental" if flags else "stable", "feature_flags": list(flags),
            "checks_executed": 3, "checks_failed": 0}


def failed(row, field, reason, **response):
    index = 2
    return {**row, "status": "diff", "category": "query_http_status" if field == "HTTP" else "query_result",
            "reason": reason, "difference": {"reason": reason, "field": field, **response},
            "checks_failed": 1, "check_index": index, "difference_fields": {field: 1},
            "query": {"expr": row["expr"], "start": 0, "end": 30_000, "step": 15_000}}


class ComparisonTests(unittest.TestCase):
    def test_comparison_distinguishes_new_regressions_and_changed_failures(self):
        stable = passing(1, "vector(1)")
        changed = passing(2, "integral(metric[1m])", [FUNCTIONS])
        resolved = passing(3, "info(metric)", [FUNCTIONS])
        blocked = {**changed, "status": "blocked", "category": "rw2_fixture_rejection", "checks_executed": 0,
                   "blocked_load": 18, "fixture": {"corpus_record": 18}, "reason": "HTTP 415: fixture rejected"}
        stable_diff = failed(stable, "series count", "series count: expected 1, got 0", http=200)
        changed_diff = failed(changed, "HTTP", "HTTP: expected 200, got 400", http=400, expected_http=200,
                              error="parse error: unsupported function integral")
        resolved_diff = failed(resolved, "HTTP", "HTTP: expected 200, got 400")

        old = diff.index_rows([stable, blocked, resolved_diff])
        new = diff.index_rows([resolved, changed_diff, stable_diff])
        groups, rows = diff.compare_rows(old, new)
        self.assertEqual([row["change"] for row in rows], ["new_regression", "failure_changed", "resolved"])
        regression, progressed, fixed = rows
        self.assertTrue(regression["new_regression"])
        self.assertEqual(regression["after"]["first_failure"]["reason"], stable_diff["reason"])
        self.assertEqual(groups["stable"]["transitions"], {"pass->diff": 1})
        self.assertIsNone(fixed["after"]["first_failure"])
        self.assertEqual(progressed["before"]["first_failure"], {
            "kind": "fixture", "corpus_record": 18, "reason": blocked["reason"], "fixture": blocked["fixture"],
        })
        first_check = progressed["after"]["first_failure"]
        self.assertEqual(first_check["check_index"], 2)
        self.assertEqual(first_check["query"], changed_diff["query"])
        self.assertEqual(first_check["error"], changed_diff["difference"]["error"])
        self.assertFalse(progressed["new_regression"])

    def test_unknown_experiment_retains_unsupported_action(self):
        row = passing(1, "future_op2(info(metric))", [FUNCTIONS])
        failure = failed(row, "HTTP", "HTTP: expected 200, got 400", error="unsupported function future_op2")
        self.assertEqual(diff.classify(row, failure), (
            "unknown_experimental", ["future_op2", "info"], ["info", "unknown_experimental"],
        ))

    def test_quoted_text_and_nested_feature_actions(self):
        row = passing(1, r'info(integral(rate(metric{hint=~"ignored\" mad_over_time("}[1m])[2m:]))', [FUNCTIONS])
        first = {**row, "category": "unsupported_integral"}
        second = {**row, "category": "unsupported_info"}
        self.assertEqual(diff.classify(first, second), ("integral", ["info", "integral"], ["info", "integral"]))
        self.assertEqual(diff.classify(row, row)[0], "unknown_experimental")
        self.assertEqual(diff.expression_actions('LIMITK by (group) (2, metric)'), {"limitk"})

    def test_rejects_mismatched_directive_identity(self):
        row = passing(1, "vector(1)")
        with self.assertRaisesRegex(ValueError, "duplicate directive"):
            diff.index_rows([row, row])
        old = diff.index_rows([row])
        with self.assertRaisesRegex(ValueError, "directive sets differ"):
            diff.compare_rows(old, {})
        with self.assertRaisesRegex(ValueError, "expression changed"):
            diff.compare_rows(old, diff.index_rows([{**row, "expr": "vector(2)"}]))

    @unittest.skipUnless(BASELINE.is_file() and SOURCE.is_dir(), "local Prometheus audit is absent")
    def test_pinned_baseline_groups_and_full_evidence(self):
        report = diff.compare(BASELINE, BASELINE, SOURCE)
        expected = {
            "info": 70, "integral": 53, "fill": 49, "start_end_step_range": 33, "min_max_of": 14,
            "limitk_limit_ratio": 42, "unquoted_utf8_names": 25, "histogram_quantiles": 23,
            "sort_by_label": 13, "ts_of": 11, "mad_over_time": 8, "double_exponential_smoothing": 4,
        }
        rows = {diff.case_key(row): row for row in report["differences"]}
        self.assertEqual(len(rows), len(report["differences"]))
        self.assertEqual(report["changes"], {"still_failing": sum(expected.values())})
        for side in ("before", "after"):
            self.assertEqual({group: counts[side]["diff"] for group, counts in report["groups"].items()
                              if counts[side].get("diff")}, expected)
            for status in diff.STATUSES:
                self.assertEqual(sum(counts[side].get(status, 0) for counts in report["groups"].values()),
                                 report[side]["counts"].get(status, 0))

        audit = json.loads(BASELINE.read_bytes())
        for source in audit["dispositions"]:
            if source["status"] == "diff":
                entry = rows[diff.case_key(source)]
                self.assertEqual(entry["expr"], source["expr"])
                self.assertEqual(entry["after"]["first_failure"], {
                    "kind": "query", "check_index": source["check_index"], "query": source["query"],
                    **source["difference"],
                })
                self.assertEqual(entry["after"]["flags"], source["feature_flags"])
        self.assertEqual(rows["testdata/fill-modifier.test", 34]["actions"], ["fill_left", "fill_right"])
        self.assertEqual(rows["testdata/histograms.test", 1076]["after"]["flags"],
                         ["promql-delayed-name-removal", FUNCTIONS])
        markdown = diff.markdown(report)
        self.assertEqual(markdown.count("\n- **testdata/"), len(rows))
        self.assertIn("unsupported aggregation limitk", markdown)


if __name__ == "__main__":
    unittest.main()
