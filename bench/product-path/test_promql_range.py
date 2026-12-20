"""Unit tests for promql-range.py fixed-arrival writer and percentile helpers."""
import importlib.util
from pathlib import Path
from threading import Event, Timer
import time
import unittest


def load_promql_range():
    path = Path(__file__).resolve().parent / "promql-range.py"
    spec = importlib.util.spec_from_file_location("promql_range", path)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


pr = load_promql_range()


class PromqlRangeTests(unittest.TestCase):
    def test_fixed_mode_maintains_arrival_rate_with_slow_acks(self):
        calls = []

        def fake_request(path, body=None):
            calls.append((path, len(body or b"")))
            time.sleep(0.025)
            return 204, b""

        stop = Event()
        timer = Timer(0.12, stop.set)
        timer.start()
        try:
            res = pr.ingest(fake_request, start=1_000_000, period_ms=10, stop=stop, mode="fixed", max_inflight=8)
        finally:
            timer.cancel()

        self.assertEqual(res["mode"], "fixed")
        self.assertEqual(res["failures"], [])
        self.assertGreaterEqual(res["acknowledged"], 8)
        self.assertEqual(res["offered"], res["acknowledged"])
        self.assertGreater(res["ack_rate_req_s"], 40.0)
        self.assertGreaterEqual(res["p99_ms"], res["p50_ms"])
        self.assertGreaterEqual(res["max_ms"], res["p99_ms"])
        self.assertIsNotNone(res["http_p50_ms"])

    def test_percentile_nearest_rank(self):
        self.assertIsNone(pr._percentile([], 0.99))
        vals = [float(i) for i in range(1, 101)]
        self.assertEqual(pr._percentile(vals, 0.50), 50.0)
        self.assertEqual(pr._percentile(vals, 0.95), 95.0)
        self.assertEqual(pr._percentile(vals, 0.99), 99.0)


if __name__ == "__main__":
    unittest.main()
