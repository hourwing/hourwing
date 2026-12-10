"""Check the invariants used to join G6 receipts from separate local or CI runs."""

from copy import deepcopy
import json
from pathlib import Path
import tempfile
import unittest

from summarize_g6 import combine


BASELINE = Path(__file__).resolve().parents[1] / "docs/evidence/m1-g6-v2-2026-12-02/v2-official.json"


class ReceiptTests(unittest.TestCase):
    def setUp(self):
        self.reference = json.loads(BASELINE.read_bytes())
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.directory = Path(tmp.name)

    def combine_rows(self, rows, seeds=1000, steps=20):
        paths = []
        for i, row in enumerate(rows):
            path = self.directory / f"receipt-{i}.json"
            path.write_text(json.dumps(row))
            paths.append(path)
        return combine(paths, "v2", 0, seeds, steps)

    def test_recorded_matrix(self):
        result = self.combine_rows([self.reference])
        self.assertEqual(result["acked_samples"], 8911)
        self.assertEqual(result["operations"]["reclaim_donors"]["effective"], 10)

    def test_intervals_counts_and_error_fields(self):
        for key, value in (
            ("passed", False), ("seed_start", 1), ("seed_start", False),
            ("steps_per_seed", 20.0), ("invariant_violations", None),
            ("failures", ""), ("max_disk_inodes", -1), ("effective_ops", []),
        ):
            with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                self.combine_rows([{**self.reference, key: value}])
        with self.assertRaisesRegex(ValueError, "interval must start"):
            self.combine_rows([self.reference, self.reference])
        with self.assertRaisesRegex(ValueError, "contiguous seeds"):
            self.combine_rows([self.reference], seeds=1001)

    def test_every_scheduled_step_has_one_outcome(self):
        row = deepcopy(self.reference)
        row["effective_ops"]["write"] -= 1
        with self.assertRaisesRegex(ValueError, "unaccounted outcomes"):
            self.combine_rows([row])
        row["ops"]["write"] -= 1
        with self.assertRaisesRegex(ValueError, "incomplete schedule"):
            self.combine_rows([row])
        row["ops"]["write"] = True
        with self.assertRaisesRegex(ValueError, "invalid count"):
            self.combine_rows([row])

    def test_counts_add_and_disk_peaks_take_the_max_across_shards(self):
        first = dict(self.reference, seed_start=0, seeds=1, steps_per_seed=1, ops={"write": 1},
                     effective_ops={"write": 1}, noop_ops={}, rejected_ops={}, acked_samples=1,
                     attempted_samples=1, max_disk_bytes=100, max_disk_inodes=2)
        second = dict(first, seed_start=1, seeds=2, ops={"write": 2}, effective_ops={},
                      noop_ops={"write": 2}, acked_samples=0, attempted_samples=0,
                      max_disk_bytes=20, max_disk_inodes=5)
        result = self.combine_rows([second, first], seeds=3, steps=1)
        self.assertEqual((result["max_disk_bytes"], result["max_disk_inodes"]), (100, 5))
        self.assertEqual(result["operations"]["write"]["effective_pct"], 33.333)
        self.assertEqual([item["seed_start"] for item in result["receipts"]], [0, 1])


if __name__ == "__main__":
    unittest.main()
