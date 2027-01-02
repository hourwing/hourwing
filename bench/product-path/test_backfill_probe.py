# SPDX-License-Identifier: Apache-2.0
"""Offline unit tests for bench/product-path/backfill-probe.py failure diagnostics."""

import importlib.util
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

BENCH = Path(__file__).resolve().parent
if str(BENCH) not in sys.path:
    sys.path.insert(0, str(BENCH))

_PROBE_SPEC = importlib.util.spec_from_file_location(
    "backfill_probe", BENCH / "backfill-probe.py"
)
backfill_probe = importlib.util.module_from_spec(_PROBE_SPEC)
_PROBE_SPEC.loader.exec_module(backfill_probe)


class BackfillProbeDiagnosticsTests(unittest.TestCase):
    def test_dump_diagnostics_emits_observed_status_metrics_and_last_40_log_lines(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / "node-1.fresh.log").write_text(
                "\n".join(f"node1-line-{i}" for i in range(1, 61)) + "\n",
                encoding="utf-8",
            )
            (root / "node-3.fresh.log").write_text(
                "WARN tablet repair failed tablet=25 error=peer response exceeds outbound budget\n",
                encoding="utf-8",
            )
            status_body = json.dumps({
                "data": {
                    "tablets": [
                        {"tablet_id": 25, "secondary_caught_up": False, "secondary_backfill_started": True},
                        {"tablet_id": 26, "secondary_caught_up": True, "secondary_backfill_started": False},
                    ],
                    "nodes": [{"node_id": 3, "healthy": True}],
                }
            }).encode()
            fake_metrics = {
                "hourwing_repair_backfill_slices_total": 0.0,
                "hourwing_repair_backfill_rows_total": 0.0,
                "hourwing_repair_backfill_received_bytes_total": 0.0,
                "hourwing_unrelated_metric": 99.0,
            }
            buf = io.StringIO()
            with patch.object(backfill_probe.latency, "get", return_value=(200, status_body)), \
                    patch.object(backfill_probe.latency, "metrics", return_value=fake_metrics):
                backfill_probe.dump_diagnostics(
                    root, 19003, [(False, False), (False, True)], 25, stream=buf
                )
            text = buf.getvalue()
            self.assertIn("observed=[(False, False), (False, True)] tablet_id=25", text)
            self.assertIn('"tablet_id": 25', text)
            self.assertNotIn('"tablet_id": 26', text)
            self.assertIn('"hourwing_repair_backfill_slices_total": 0.0', text)
            self.assertNotIn("hourwing_unrelated_metric", text)
            self.assertIn("node1-line-21", text)
            self.assertIn("node1-line-60", text)
            self.assertNotIn("node1-line-20\n", text)
            self.assertIn("peer response exceeds outbound budget", text)

    def test_dump_diagnostics_survives_unreachable_observer_and_preserves_logs(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / "node-2.fresh.log").write_text("node2-shutdown-ok\n", encoding="utf-8")
            buf = io.StringIO()
            with patch.object(backfill_probe.latency, "get", side_effect=OSError("refused")), \
                    patch.object(backfill_probe.latency, "metrics", side_effect=OSError("refused")):
                backfill_probe.dump_diagnostics(root, 19002, [(False, True)], 25, stream=buf)
            text = buf.getvalue()
            self.assertIn("status_cluster_error=OSError('refused')", text)
            self.assertIn("repair_backfill_metrics_error=OSError('refused')", text)
            self.assertIn("node2-shutdown-ok", text)


if __name__ == "__main__":
    unittest.main()
