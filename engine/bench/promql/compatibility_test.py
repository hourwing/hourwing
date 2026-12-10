import contextlib
from pathlib import Path
import unittest
from unittest.mock import patch

import replay


class ResponseTests(unittest.TestCase):
    check = {"resultType": "vector", "result": [{"metric": {"job": "api"}, "value": [0, "1"]}],
             "warnings": ["warning"], "infos": ["info"]}

    def body(self, result_type="vector"):
        return {"status": "success", "data": {"resultType": result_type, "result": self.check["result"]},
                "warnings": ["warning"], "infos": ["info"]}

    def test_compares_wire_type_independently_of_result(self):
        replay.compare_response(200, self.body(), self.check, False)
        with self.assertRaisesRegex(replay.Difference, "result type"):
            replay.compare_response(200, self.body("matrix"), self.check, False)

    def test_compares_warning_and_info_values_and_shapes(self):
        for field in ("warnings", "infos"):
            with self.subTest(field=field):
                for changed in ([], None, "info", ["different"]):
                    body = self.body()
                    body[field] = changed
                    with self.assertRaisesRegex(replay.Difference, field):
                        replay.compare_response(200, body, self.check, False)

    def test_compares_http_and_error_envelope(self):
        query = {"errorType": "execution", "error": "failed"}
        body = {"status": "error", **query}
        replay.compare_response(422, body, query, False)
        with self.assertRaisesRegex(replay.Difference, "HTTP"):
            replay.compare_response(400, body, query, False)
        with self.assertRaisesRegex(replay.Difference, "error message"):
            replay.compare_response(422, {**body, "error": "different"}, query, False)

    def test_instant_vector_order_depends_on_directive(self):
        original = self.check["result"] + [{"metric": {"job": "db"}, "value": [0, "1"]}]
        reversed_order = list(reversed(original))
        replay.compare_result(reversed_order, original, "vector", False)
        with self.assertRaisesRegex(replay.Difference, "labels"):
            replay.compare_result(reversed_order, original, "vector", True)

    def test_histogram_bucket_and_timestamp_are_typed(self):
        original = [0, {"count": "1", "sum": "0.3", "buckets": [[0, "0", "0.3", "1"]]}]
        replay.point(original, original, histogram=True)
        with self.assertRaisesRegex(replay.Difference, "timestamp"):
            replay.point([False, original[1]], original, histogram=True)
        with self.assertRaisesRegex(replay.Difference, "boundary rule"):
            changed = [0, {**original[1], "buckets": [[1, "0", "0.3", "1"]]}]
            replay.point(changed, original, histogram=True)


class CoverageTests(unittest.TestCase):
    def test_query_diff_does_not_poison_the_fixture_or_skip_derived_checks(self):
        filename = "testdata/example.test"
        reset = {"op": "reset", "file": filename}
        load = {"op": "load"}
        manifest = {"op": "manifest"}

        def case(line, at):
            return {"op": "case", "file": filename, "line": line, "expr": "vector(1)",
                    "checks": [{"at": t, "expr": "vector(1)"} for t in at], "ordered": False}

        records = [reset, case(1, [0, 1]), case(2, [0]), load, case(3, [0]), reset,
                   case(4, [0]), manifest]
        groups = {"example": [(filename, 1), (filename, 2), (filename, 3), (filename, 4)]}
        with (patch.object(replay, "corpus_records", return_value=(records, {})),
              patch.object(replay, "commitments", return_value=groups),
              patch.object(replay, "sha256", return_value="test-hash"),
              patch.object(replay, "serve", side_effect=lambda _: contextlib.nullcontext(object())),
              patch.object(replay, "write_fixture", return_value={"http": 415, "reason": "fixture"}),
              patch.object(replay, "check_query", side_effect=[
                  {"field": "HTTP", "reason": "HTTP: failed"}, None, None, None]) as check):
            receipt = replay.replay(Path("binary"), Path("corpus"), commitments_only=True)
        self.assertEqual(check.call_count, 4)
        self.assertEqual(receipt["checks_executed"], 4)
        self.assertEqual(receipt["checks_generated"], 5)
        self.assertEqual([r["status"] for r in receipt["results"]],
                         ["failed", "passed", "fixture_rejected", "passed"])
        self.assertEqual(receipt["results"][2]["blocked_load"], 4)

    def test_targeted_replay_keeps_only_the_fixture_prefix(self):
        reset = {"op": "reset", "file": "example"}
        load = {"op": "load"}
        case = {"op": "case", "file": "example", "line": 1}
        other = {**case, "line": 2}
        records = [reset, load, other, case, load, other, reset, load, other, {"op": "manifest"}]
        self.assertEqual(list(replay.selected_segments(records, {("example", 1)})),
                         [(1, reset), (2, load), (4, case)])


if __name__ == "__main__":
    unittest.main()
