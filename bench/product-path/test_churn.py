"""Small, offline tests for churn.py. No sockets, binaries or storage processes."""

import contextlib
import io
import json
import unittest
from collections import defaultdict
from types import SimpleNamespace
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

import churn


def options(*extra):
    return churn.parse_args(["hourwing", "--out", "receipt.json", *extra])


class Clock:
    now = 1_800_000_000.0

    def time(self):
        return self.now

    monotonic = time

    def pause(self, seconds):
        self.now += max(0, seconds)


class ChurnTests(unittest.TestCase):
    def test_new_ids_share_one_deadline_with_the_hot_ids(self):
        args = options("--series", "90", "--cold-per-period", "10", "--period", "5",
                       "--rounds", "8", "--batch", "10")
        report = churn.new_report(args)
        clock = Clock()
        writers = Mock()
        writers.submit.return_value.result.return_value = 10
        guard = SimpleNamespace(cluster=Mock(http={1: 1}), pause=clock.pause, sample=lambda: [1])
        start = clock.monotonic()
        with (patch.object(churn, "time", clock), contextlib.redirect_stdout(io.StringIO()),
              patch.object(churn.latency, "metrics", return_value={})):
            churn.timed_churn(args, report, guard, writers)
        self.assertEqual(clock.monotonic() - start, 40)
        self.assertEqual(report["unique_ids"], 180)
        self.assertEqual(report["planned_points"], 910)
        self.assertEqual(report["acknowledged_points"], 800)
        self.assertEqual(report["waves"][-1]["first"], 160)
        self.assertEqual([churn.history_block(i, 90, 10) for i in (89, 90, 99, 100, 179)],
                         [0, 1, 1, 2, 9])
        self.assertTrue(report["within_deadlines"])

    def test_alternating_sets(self):
        waves = list(churn.churn_waves(7, 3, 100_000))
        self.assertEqual([w.kind for w in waves], ["hot", "cold"] * 3)
        self.assertEqual([w.first for w in waves], [0, 7, 0, 14, 0, 21])
        for hot, cold in zip(waves[::2], waves[1::2]):
            self.assertLess(100_000 - hot.seconds, churn.WINDOW)
            self.assertGreater(100_000 - cold.seconds, churn.WINDOW + churn.BUCKET)
        self.assertGreater(waves[3].seconds - waves[1].seconds, churn.WINDOW)

    def test_round_trip_with_partial_batches_and_two_restarts(self):
        args = options("--series", "5", "--batch", "3", "--rounds", "2", "--writers", "1")
        report = churn.new_report(args)
        report["groups"] = 3
        clock = Clock()
        cluster = Mock(http={1: 1, 2: 2, 3: 3})
        cluster.stop.return_value = {}
        guard = SimpleNamespace(cluster=cluster, pause=clock.pause, sample=lambda: [1, 2, 3],
                                monitoring=contextlib.nullcontext, error=None)
        storage = defaultdict(list)
        sizes = []

        def post(port, path, rows, timeout):
            sizes.append(len(rows))
            for labels, stamp, value in rows:
                storage[tuple(labels.items())].append((stamp * 1000, value))
            return 204, b""

        def get(port, path, timeout):
            selector = parse_qs(urlsplit(path).query)["match[]"][0]
            group = selector.split('"')[1]
            rows = []
            for key, points in storage.items():
                if dict(key)["instance"] == group:
                    timestamps, values = zip(*sorted(points))
                    rows.append(json.dumps(dict(metric=dict(key), timestamps=timestamps, values=values)))
            return 200, "\n".join(rows).encode()

        def metrics(port):
            active = sum(max(t for t, _ in points) / 1000 + 7200 > clock.time()
                         for points in storage.values())
            return {"hourwing_active_series": active if port == 1 else 0,
                    "hourwing_series_directory_entries": len(storage) if port < 3 else 0,
                    "hourwing_tablet_maintenance_failed": 0}

        with (patch.object(churn, "time", clock), patch.object(churn, "Guard", return_value=guard),
              patch.object(churn, "wait_ready"), patch.object(churn.online, "verify_replicas", return_value=64),
              patch.object(churn.mixed.wire, "write_payload", list),
              patch.object(churn.latency, "post", post), patch.object(churn.latency, "get", get),
              patch.object(churn.latency, "metrics", metrics), contextlib.redirect_stdout(io.StringIO())):
            churn.run(args, cluster, report)
        self.assertEqual([call.args[0] for call in cluster.launch.call_args_list], [True, False, False])
        self.assertEqual(cluster.stop.call_count, 3)
        self.assertEqual(sizes, [3, 2] * 7)
        self.assertEqual(len(storage), 20)
        self.assertEqual(report["acknowledged_points"], report["planned_points"])
        self.assertTrue(report["within_deadlines"])
        stages = report["stages"]
        self.assertEqual([stages[name]["verified_points"] for name in
                          ("live", "restarted", "late_live", "late_restarted")], [25, 25, 35, 35])
        self.assertEqual(stages["expiry"]["baseline"], [5, 0, 0])
        self.assertEqual(stages["expiry"]["before"], [10, 0, 0])
        self.assertEqual(stages["expiry"]["after"], [5, 0, 0])
        for index in (0, 5):
            points = storage[tuple(churn.labels(index, 3).items())]
            self.assertLess(points[-1][0], points[0][0])

    def test_raw_export_rejects_corruption(self):
        row = dict(metric=churn.labels(1, 2), timestamps=[1000, 2000], values=[11, 1])

        def verify(*rows):
            body = "\n".join(json.dumps(r) for r in rows).encode()
            return churn.verify_group(body, 1, 2, 2, 2, {0: [(1000, 10), (2000, 0)]})

        self.assertEqual(verify(row), 2)
        for rows in ([], [row, row], [dict(row, metric=churn.labels(3, 2))],
                     [dict(row, metric=dict(row["metric"], namespace="wrong"))],
                     [dict(row, timestamps=[2000, 1000])], [dict(row, timestamps=[1000, 1000])],
                     [dict(row, values=[11, True])], [dict(row, values=[11, 2])],
                     [dict(row, values=[11])], [dict(row, values=[11, 1, 3])]):
            with self.subTest(rows=rows), self.assertRaises(RuntimeError):
                verify(*rows)

    def test_tail_growth_and_insufficient_history(self):
        waves = [dict(kind="cold", rss_mib=[n, 3, 1]) for n in (1, 2, 3, 4, 10, 15, 20, 25)]
        waves.append(dict(kind="hot", rss_mib=[900, 0, 0]))
        observed = churn.memory_summary(waves, 14)
        self.assertFalse(observed["plateau"])
        self.assertEqual(observed["node_growth_mib"], [24, 0, 0])
        self.assertEqual(observed["tail_slope_mib_per_round"], 5)
        self.assertEqual(observed["tail_span_mib"], 15)
        for length in (1, 6, 7):
            self.assertIsNone(churn.memory_summary(waves[:length], 64)["plateau"])
        self.assertTrue(churn.memory_summary(waves[:4] * 2, 4)["plateau"])

    def test_deadlines_do_not_slide_or_round_away_a_miss(self):
        args = options("--series", "1", "--period", "1", "--rounds", "1")
        report = churn.new_report(args)
        clock = Clock()
        guard = SimpleNamespace(cluster=Mock(http={1: 1}), pause=clock.pause, sample=lambda: [1])
        writers = Mock()
        durations = iter([1.000001, 1.0])

        def result():
            clock.pause(next(durations))
            return 1

        writers.submit.return_value.result.side_effect = result
        mapped = "hourwing_identity_mapped_bytes"
        with (patch.object(churn, "time", clock), contextlib.redirect_stdout(io.StringIO()),
              patch.object(churn.latency, "metrics", return_value={mapped: 256})):
            churn.timed_churn(args, report, guard, writers)
        self.assertEqual(report["waves"][1]["memory_counters"][mapped], 256)
        self.assertFalse(report["within_deadlines"])
        self.assertTrue(all(w["missed_deadline"] for w in report["waves"]))
        self.assertGreater(report["waves"][1]["start_lag_ms"], 0)
        self.assertLess(report["waves"][0]["lag_ms"], 0.01)

    def test_guard_failure_terminates_local_nodes(self):
        args = options("--rss-mib", "2")
        cluster = Mock(procs={})
        with (patch.object(churn.capacity, "swap_mib", return_value=0),
              patch.object(churn.capacity, "sys", platform="test"),
              patch.object(churn, "sys", platform="test"),
              patch.object(churn.capacity.shutil, "disk_usage", return_value=Mock(free=2**40)),
              patch.object(churn.latency, "rss_bytes", return_value=2**20)):
            guard = churn.Guard(args, cluster, {})
            guard.sample()
            cluster.procs = {i: Mock() for i in range(3)}
            with patch.object(guard.done, "wait", side_effect=[False, True]):
                guard.watch()
            with self.assertRaisesRegex(RuntimeError, "resource guard"):
                guard.pause(0)
        self.assertEqual(guard.report["peak_total_mib"], 3)
        self.assertEqual(guard.report["peak_sampled_rss_mib"], [1, 1, 1])
        for proc in cluster.procs.values():
            proc.terminate.assert_called_once()

    def test_preflight_failure_writes_incomplete_receipt_without_launching(self):
        output = io.StringIO()
        guard = Mock()
        guard.sample.side_effect = RuntimeError("resource guard: low disk")
        with (patch.object(churn.Path, "open", side_effect=[contextlib.nullcontext(output), io.BytesIO(b"x")]),
              patch.object(churn.tempfile, "TemporaryDirectory", return_value=contextlib.nullcontext("mock")),
              patch.object(churn, "local_cluster", return_value=guard.cluster),
              patch.object(churn, "Guard", return_value=guard), contextlib.redirect_stdout(io.StringIO()),
              self.assertRaisesRegex(RuntimeError, "low disk")):
            churn.main(["hourwing", "--out", "receipt.json"])
        guard.cluster.launch.assert_not_called()
        receipt = json.loads(output.getvalue())
        self.assertIn("low disk", receipt["error"])
        self.assertFalse(receipt["completed"])
        self.assertFalse(receipt["stages"]["fresh_preflight"]["completed"])
        self.assertIsNone(receipt["within_deadlines"])
        self.assertIsNone(receipt["memory"])

    def test_failed_shutdown_preserves_original_error(self):
        proc = Mock()
        proc.poll.return_value = None
        cluster = Mock(procs={1: proc})
        cluster.stop.side_effect = RuntimeError("failed stop")
        guard = SimpleNamespace(cluster=cluster, sample=lambda: [], monitoring=contextlib.nullcontext)
        report = churn.new_report(options())
        with (patch.object(churn, "wait_ready"), contextlib.redirect_stdout(io.StringIO()),
              self.assertRaisesRegex(RuntimeError, "original failure")):
            with churn.running(report, guard, "fresh"):
                raise RuntimeError("original failure")
        self.assertEqual(report["stop_error"], "failed stop")
        self.assertFalse(report["stages"]["fresh_stop"]["completed"])
        proc.kill.assert_called_once()
        proc.wait.assert_called_once()

    def test_invalid_limits(self):
        for flag, value in (("--reserve-disk-mib", "0"), ("--swap-growth-mib", "-1"),
                            ("--rss-mib", "0"), ("--period", "nan"), ("--period", "900"),
                            ("--writers", "9"), ("--batch", "20001"), ("--rounds", "0")):
            with self.subTest(flag=flag), contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                options(flag, value)


if __name__ == "__main__":
    unittest.main()
