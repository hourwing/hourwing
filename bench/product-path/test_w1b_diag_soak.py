#!/usr/bin/env python3
"""Offline unit tests for w1b_diag_soak.py UTF-8 metrics parsing (bytes.startswith fix)."""

import importlib.util
from pathlib import Path
import unittest

SPEC = importlib.util.spec_from_file_location(
    "w1b_diag_soak", Path(__file__).resolve().with_name("w1b_diag_soak.py")
)
mod = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(mod)


class W1bDiagSoakMetricsTest(unittest.TestCase):
    def test_parse_prometheus_metrics_text_handles_bytes_and_labeled_series(self):
        raw = (
            b"# HELP hourwing_active_series Active series\n"
            b"# TYPE hourwing_active_series gauge\n"
            b"hourwing_active_series 90000\n"
            b'hourwing_pagefile_mapped_bytes{kind="directory"} 4096\n'
            b'hourwing_pagefile_mapped_bytes{kind="label"} 8192\n'
        )
        parsed = mod.parse_prometheus_metrics_text(raw)
        self.assertEqual(parsed["hourwing_active_series"], 90000.0)
        self.assertEqual(parsed['hourwing_pagefile_mapped_bytes{kind="directory"}'], 4096.0)
        self.assertEqual(parsed['hourwing_pagefile_mapped_bytes{kind="label"}'], 8192.0)

    def test_parse_prometheus_metrics_text_rejects_non_finite_values(self):
        with self.assertRaisesRegex(RuntimeError, "non-finite"):
            mod.parse_prometheus_metrics_text(b"hourwing_active_series NaN\n")


if __name__ == "__main__":
    unittest.main()
