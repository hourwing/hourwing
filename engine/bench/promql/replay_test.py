from contextlib import ExitStack, nullcontext
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import call, patch

import replay


class FeatureGroupReplayTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        source_file = "testdata/functions.test"
        flag = "promql-experimental-functions"
        expr = "integral(metric[1m])"
        self.checks = [
            {"expr": expr, "at": 60_000},
            {"expr": expr, "start": 60_000, "end": 120_000, "step": 60_000},
            {"expr": "integral(metric[1m] @ 60)", "at": 120_000},
        ]
        self.directive = {"op": "case", "file": source_file, "line": 2, "expr": expr,
                          "ordered": False, "checks": self.checks}
        mixed_expr = f"info({expr})"
        mixed = {**self.directive, "line": 1, "expr": mixed_expr, "checks": [{"expr": mixed_expr, "at": 60_000}]}
        self.prefix = [{"op": "load", "label": label} for label in ("first", "second")]
        self.records = [{"op": "reset", "file": source_file}, self.prefix[0], mixed, self.prefix[1],
                        self.directive, {"op": "load", "label": "later"}, {"op": "manifest"}]
        self.difference = {"field": "HTTP", "reason": "HTTP: expected 200, got 400"}
        rows = [{"file": row["file"], "line": row["line"], "expr": row["expr"], "feature_flags": [flag],
                 "status": "diff", "stability": "experimental", "category": category,
                 "checks_executed": len(row["checks"]), "checks_failed": 1, "check_index": 1,
                 "reason": self.difference["reason"], "difference": self.difference,
                 "difference_fields": {"HTTP": 1}, "query": row["checks"][0]}
                for row, category in ((mixed, "unsupported_info"), (self.directive, "unsupported_integral"))]
        self.flags = {replay.case_key(row): {flag} for row in rows}
        self.provenance = {"corpus_sha256": "corpus_hash", "corpus_semantic_sha256": "semantic_hash"}
        self.audit = self.root / "earlier-audit.json"
        self.audit.write_text(json.dumps({
            "mode": "full", "reference": replay.REFERENCE, "reference_revision": replay.REVISION,
            **self.provenance, "binary_sha256": "previous_hash", "directives": 2,
            "checks_generated": 4, "checks_executed": 4, "counts": {"diff": 2},
            "by_stability": {"stable": {}, "experimental": {"diff": 2}}, "dispositions": rows,
        }))
        self.source = self.root / "upstream-source"
        self.testdata = self.source / "promql/promqltest" / source_file
        self.testdata.parent.mkdir(parents=True)
        self.testdata.write_text(f"eval instant at 1m {mixed_expr}\neval instant at 1m {expr}\n")
        coverage = patch.dict(replay.GROUP_COVERAGE, integral=(1, 3))
        coverage.start()
        self.addCleanup(coverage.stop)

    def test_primary_group_replays_fixture_prefix_and_every_derived_check(self):
        connection = object()
        binary = self.root / "candidate"
        binary.write_bytes(b"candidate")
        corpus = self.root / "corpus"
        with ExitStack() as mocks:
            mocks.enter_context(patch.object(replay, "corpus_records", return_value=(self.records, self.provenance)))
            mocks.enter_context(patch.object(replay, "feature_flags", return_value=self.flags))
            mocks.enter_context(patch.object(replay, "serve", return_value=nullcontext(connection)))
            write = mocks.enter_context(patch.object(replay, "write_fixture", return_value={"http": 204}))
            query = mocks.enter_context(patch.object(replay, "check_query", side_effect=[self.difference, None, self.difference]))
            report = replay.replay(binary, corpus, feature_group="integral", group_audit=self.audit,
                                   reference_source=self.source)

        self.assertEqual(write.call_args_list, [call(connection, record) for record in self.prefix])
        self.assertEqual(query.call_args_list, [call(connection, check, False) for check in self.checks])
        self.assertEqual([receipt["corpus_record"] for receipt in report["loads"]], [2, 4])
        self.assertEqual(report["mode"], "feature-group")
        self.assertEqual(report["feature_group"], "integral")
        self.assertEqual(report["previous_full_audit"]["sha256"], replay.sha256(self.audit))
        self.assertEqual(report["reference_source"], str(self.source.resolve()))
        self.assertEqual(report["commitments"], {})
        self.assertEqual((report["cases"], report["checks_generated"], report["checks_executed"]), (1, 3, 3))
        result, = report["results"]
        self.assertEqual(replay.case_key(result), replay.case_key(self.directive))
        self.assertEqual(result["checks_failed"], 2)
        self.assertEqual([row["check_index"] for row in result["differences"]], [1, 3])

    def test_explicit_audit_can_change_but_must_bind_the_same_corpus(self):
        second = self.root / "new-audit.json"
        audit = json.loads(self.audit.read_bytes())
        second.write_text(json.dumps({**audit, "binary_sha256": "other_baseline_hash"}))
        original, selected = replay.select_feature_group(
            "integral", self.audit, self.source, self.records, self.provenance, self.flags)
        other, other_selected = replay.select_feature_group(
            "integral", second, self.source, self.records, self.provenance, self.flags)
        self.assertEqual(selected, other_selected)
        self.assertEqual(other["sha256"], replay.sha256(second))
        self.assertNotEqual(original["sha256"], other["sha256"])
        with self.assertRaisesRegex(ValueError, "audit uses a different corpus"):
            replay.select_feature_group("integral", second, self.source, self.records,
                                        {**self.provenance, "corpus_sha256": "different"}, self.flags)

    def test_frozen_corrected_gzip_is_accepted_only_as_the_same_historical_corpus(self):
        fresh = {**self.provenance, "corpus_semantic_sha256": replay.CORRECTED_SHA256}
        audit = {**json.loads(self.audit.read_bytes()), **fresh, "corpus_sha256": replay.ARCHIVED_CORRECTED_GZIP}
        self.audit.write_text(json.dumps(audit))
        previous, _ = replay.verified_audit(self.audit, self.records, fresh, self.flags, historical=True)
        self.assertEqual(previous["corpus_sha256"], replay.ARCHIVED_CORRECTED_GZIP)
        with self.assertRaisesRegex(ValueError, "different corpus"):
            replay.verified_audit(self.audit, self.records, fresh, self.flags)
        self.audit.write_text(json.dumps({**audit, "corpus_semantic_sha256": "changed-oracle"}))
        with self.assertRaisesRegex(ValueError, "different corpus"):
            replay.verified_audit(self.audit, self.records, fresh, self.flags, historical=True)

    def test_source_directive_must_match_the_audit(self):
        self.testdata.write_text("eval instant at 1m vector(1)\neval instant at 1m vector(2)\n")
        with self.assertRaisesRegex(ValueError, "directive expression disagrees"):
            replay.select_feature_group("integral", self.audit, self.source, self.records, self.provenance, self.flags)

    def test_single_node_flag_forwards_to_serve_and_records_server_mode(self):
        connection = object()
        binary = self.root / "hourwing"
        binary.write_bytes(b"hourwing")
        corpus = self.root / "corpus"
        with ExitStack() as mocks:
            mocks.enter_context(patch.object(replay, "corpus_records", return_value=(self.records, self.provenance)))
            mocks.enter_context(patch.object(replay, "feature_flags", return_value=self.flags))
            serve_mock = mocks.enter_context(patch.object(replay, "serve", return_value=nullcontext(connection)))
            mocks.enter_context(patch.object(replay, "write_fixture", return_value={"http": 204}))
            mocks.enter_context(patch.object(replay, "check_query", return_value=None))
            report = replay.replay(binary, corpus, feature_group="integral", group_audit=self.audit,
                                   reference_source=self.source, single_node=True)
        serve_mock.assert_called_once_with(binary, single_node=True)
        self.assertEqual(report["server_mode"], "single-node")


if __name__ == "__main__":
    unittest.main()
