"""Offline tests for churn and capacity. No sockets, binaries or storage processes."""

import contextlib
import io
import json
import unittest
from collections import defaultdict
from types import SimpleNamespace
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

import churn
from churn import capacity


def options(*extra):
    return churn.parse_args(["hourwing", "--out", "receipt.json", *extra])


class Clock:
    now = 1_800_000_000.0

    def time(self):
        return self.now

    monotonic = time

    def pause(self, seconds):
        self.now += max(0, seconds)


@contextlib.contextmanager
def capacity_receipt():
    cluster = Mock(http={1: 11, 2: 12, 3: 13}, procs={i: Mock(pid=i) for i in (1, 2, 3)})
    cluster.stop.side_effect = [{str(i): (base + i) * capacity.MIB for i in (1, 2, 3)}
                                for base in (10, 20)]
    with (patch.object(capacity.Path, "read_bytes", return_value=b"x"),
          patch.object(capacity.Path, "read_text", return_value="{}"),
          patch.object(capacity.Path, "write_text") as output,
          patch.object(capacity.tempfile, "TemporaryDirectory", return_value=contextlib.nullcontext("mock")),
          patch.object(capacity.latency, "Cluster", return_value=cluster),
          contextlib.redirect_stdout(io.StringIO())):
        yield cluster, lambda: json.loads(output.call_args.args[0])


class ChurnTests(unittest.TestCase):
    def test_capacity_deadline_exit_preserves_schedule_and_both_audits(self):
        clock = Clock()
        epoch = clock.now
        metrics = dict.fromkeys(capacity.REQUIRED_METRICS, 0)
        metrics["hourwing_memory_target_bytes"] = 1024 * capacity.MIB
        state = {"nodes": [{"active_series": capacity.COHORT}]}
        delays = iter([0, 0, 5.00001, 0])

        def write(*args):
            clock.pause(next(delays))
            return (1, 0, 0, 1)

        def submit(fn, *args):
            value = fn(*args)
            return SimpleNamespace(result=lambda: value)

        pool = SimpleNamespace(submit=submit)
        with (capacity_receipt() as (cluster, receipt),
              patch.object(capacity, "time", clock),
              patch.object(capacity, "ThreadPoolExecutor", side_effect=lambda _: contextlib.nullcontext(pool)),
              patch.object(capacity, "swap_mib", return_value=0),
              patch.object(capacity, "sys", platform="test"),
              patch.object(capacity.shutil, "disk_usage", return_value=Mock(free=2**40)),
              patch.object(capacity.latency, "rss_bytes", side_effect=lambda pid: pid * capacity.MIB),
              patch.object(capacity.latency, "metrics", return_value=metrics) as scrape,
              patch.object(capacity.mixed, "batches", return_value=[[]]),
              patch.object(capacity.mixed, "pause", side_effect=lambda due: clock.pause(due - clock.now)),
              patch.object(capacity.mixed, "read", return_value=("single", 1, None)) as read,
              patch.object(capacity, "write", side_effect=write) as send,
              patch.object(capacity.online, "status", return_value=state),
              patch.object(capacity.online, "ready", return_value=True),
              patch.object(capacity.online, "verify_replicas", return_value=64),
              patch.object(capacity.online, "verify_history", return_value=4 * capacity.COHORT) as verify,
              self.assertRaisesRegex(SystemExit, "write deadline missed")):
            capacity.main(["hourwing", "--out", "receipt.json", "--batch", str(capacity.COHORT)])
        report = receipt()
        self.assertTrue(report["completed"])
        self.assertFalse(report["passed"])
        self.assertEqual(report["failure_reasons"], ["write deadline missed"])
        self.assertEqual([c.args[-1] - epoch for c in send.call_args_list], [0, 0, 0, 5])
        self.assertEqual([c.args[-1] - epoch for c in read.call_args_list], [i / 2 for i in range(20)])
        self.assertEqual((verify.call_count, scrape.call_count, cluster.stop.call_count), (2, 3, 2))
        self.assertEqual(report["memory"]["round_end_mib"], [6, 6])
        self.assertNotIn("tail_slope_mib_per_10k_cold_ids", report["memory"])
        for phase, peak in (("fresh", 12), ("restart", 22)):
            self.assertEqual(report["rss_peaks_mib"][phase]["lifetime"]["2"], peak)
            self.assertEqual(report["rss_peaks_mib"][phase]["running"]["2"], 2)

    def test_capacity_failed_stop_cannot_pass(self):
        with (capacity_receipt() as (cluster, receipt), patch.object(capacity, "run"),
              self.assertRaisesRegex(RuntimeError, "stop failed")):
            cluster.stop.side_effect = RuntimeError("stop failed")
            capacity.main(["hourwing", "--out", "receipt.json"])
        self.assertFalse(receipt()["completed"])
        self.assertFalse(receipt()["passed"])
        self.assertEqual(receipt()["failure_reasons"], ["stop failed"])

    def test_missing_metric_on_one_node_fails_closed(self):
        report = dict(waves=[], **capacity.result_fields())
        report.update(completed=True, within_deadlines=True)
        good = dict.fromkeys(capacity.REQUIRED_METRICS, 0)
        bad = good.copy()
        key = "hourwing_identity_page_failures_total"
        del bad[key]
        capacity.check_metrics(report, Mock(http={1: 11, 2: 12, 3: 13}), [good, bad, good], "timed")
        capacity.finish_report(report)
        self.assertEqual(report["missing_metrics"], {"timed": {"2": [key]}})
        self.assertFalse(report["passed"])
        self.assertTrue(report["failure_reasons"])

    def test_wrong_target_or_failed_paging_cannot_pass(self):
        report = dict(waves=[], node_target_mib=256, **capacity.result_fields())
        report.update(completed=True, within_deadlines=True)
        first = dict.fromkeys(capacity.REQUIRED_METRICS, 0)
        second = dict(first, hourwing_memory_target_bytes=256 * capacity.MIB,
                      hourwing_series_bounds_failures_total=1)
        capacity.check_metrics(report, Mock(http={1: 11, 2: 12}), [first, second], "live")
        capacity.finish_report(report)
        self.assertFalse(report["passed"])
        self.assertEqual(report["invalid_metrics"]["live"], {
            "1": {"hourwing_memory_target_bytes": 0},
            "2": {"hourwing_series_bounds_failures_total": 1}})

    def test_capacity_cost_includes_queue_encoding_and_http(self):
        with (patch.object(churn.capacity, "time") as timer,
              patch.object(churn.latency, "post", return_value=(204, b"")) as send):
            timer.monotonic.side_effect = [0.050, 0.065, 0.107]
            times = churn.capacity.write(1000, [b"prefix"], 0, b"sample", 0.020)
        self.assertEqual(times, (87, 30, 15, 42))
        self.assertEqual(send.call_count, 1)
        self.assertEqual(send.call_args.kwargs, {"timeout": 30})

    def test_capacity_records_failure_without_a_client_retry(self):
        with patch.object(churn.latency, "post", return_value=(503, b"unavailable")) as send:
            with self.assertRaisesRegex(RuntimeError, "HTTP 503"):
                churn.capacity.write(1000, [b"prefix"], 0, b"sample", 0)
        self.assertEqual(send.call_count, 1)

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
              patch.object(churn.latency, "metrics", return_value=dict.fromkeys(capacity.REQUIRED_METRICS, 0))):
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
            return {**dict.fromkeys(capacity.REQUIRED_METRICS, 0),
                    "hourwing_active_series": active if port == 1 else 0,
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

    def test_drift_and_independent_low_water_marks_are_diagnostic(self):
        waves = [dict(kind="cold", count=5000, rss_mib=[10 + 3 * i, 20 - i, 1]) for i in range(17)]
        summary = churn.memory_summary(waves, 14)
        self.assertEqual(summary["tail_rounds"], 8)
        self.assertEqual(summary["node_tail_slope_mib_per_round"], [3, -1, 0])
        self.assertEqual(summary["tail_slope_mib_per_10k_cold_ids"], 4)
        self.assertEqual(summary["node_tail_slope_mib_per_10k_cold_ids"], [6, -2, 0])
        self.assertEqual(summary["low_water_8_rounds"], [
            dict(first_round=1, total_mib=31, node_mib=[10, 13, 1]),
            dict(first_round=9, total_mib=47, node_mib=[34, 5, 1])])
        self.assertTrue(summary["plateau"])
        report = churn.new_report(options())
        report.update(completed=True, within_deadlines=True, memory=summary)
        capacity.finish_report(report)
        self.assertTrue(report["passed"])
        self.assertEqual(report["failure_reasons"], [])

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
        metrics = dict.fromkeys(capacity.REQUIRED_METRICS, 0)
        metrics[mapped] = 256
        with (patch.object(churn, "time", clock), contextlib.redirect_stdout(io.StringIO()),
              patch.object(churn.latency, "metrics", return_value=metrics)):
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

    def test_churn_completed_is_distinct_from_passed(self):
        for plateau, expected in [(True, []), (False, ["RSS tail band exceeded"]),
                                  (None, ["too few rounds to assess RSS"])]:
            output = io.StringIO()

            def run(args, cluster, report):
                report.update(within_deadlines=True, memory={"plateau": plateau})

            with (self.subTest(plateau=plateau), contextlib.redirect_stdout(io.StringIO()),
                  patch.object(churn.Path, "open", side_effect=[contextlib.nullcontext(output), io.BytesIO(b"x")]),
                  patch.object(churn.tempfile, "TemporaryDirectory", return_value=contextlib.nullcontext("mock")),
                  patch.object(churn, "local_cluster"), patch.object(churn, "run", run),
                  self.assertRaises(SystemExit) if expected else contextlib.nullcontext()):
                churn.main(["hourwing", "--out", "receipt.json"])
            report = json.loads(output.getvalue())
            self.assertTrue(report["completed"])
            self.assertEqual(report["passed"], not expected)
            self.assertEqual(report["failure_reasons"], expected)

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
        self.assertFalse(receipt["passed"])
        self.assertEqual(receipt["failure_reasons"], [receipt["error"]])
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
