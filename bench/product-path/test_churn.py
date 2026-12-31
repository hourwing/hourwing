"""Offline tests for churn and capacity. No sockets, binaries or storage processes."""

import contextlib
import io
import json
import unittest
from collections import defaultdict
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, patch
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
        start = clock.now
        ports = [11, 12, 13]
        epoch = start + len(ports)  # One second per baseline scrape, outside the timed waves.
        metrics = dict.fromkeys(capacity.REQUIRED_METRICS, 0)
        metrics["hourwing_memory_target_bytes"] = 1024 * capacity.MIB
        node_metrics = {
            11: (
                {
                    "hourwing_storage_slow_syncs_total": 10.0,
                    'hourwing_operation_seconds_count{stage="write"}': 100.0,
                    'hourwing_operation_seconds_sum{stage="write"}': 0.125,
                },
                {
                    "hourwing_storage_slow_syncs_total": 12.0,
                    'hourwing_operation_seconds_count{stage="write"}': 113.0,
                    'hourwing_operation_seconds_sum{stage="write"}': 0.625,
                },
            ),
            12: (
                {
                    "hourwing_storage_slow_syncs_total": 20.0,
                    'hourwing_operation_seconds_count{stage="write"}': 200.0,
                    'hourwing_operation_seconds_sum{stage="write"}': 0.25,
                },
                {
                    "hourwing_storage_slow_syncs_total": 25.0,
                    'hourwing_operation_seconds_count{stage="write"}': 219.0,
                    'hourwing_operation_seconds_sum{stage="write"}': 1.5,
                },
            ),
            13: (
                {
                    "hourwing_storage_slow_syncs_total": 30.0,
                    'hourwing_operation_seconds_count{stage="write"}': 300.0,
                    'hourwing_operation_seconds_sum{stage="write"}': 0.375,
                },
                {
                    "hourwing_storage_slow_syncs_total": 38.0,
                    'hourwing_operation_seconds_count{stage="write"}': 329.0,
                    'hourwing_operation_seconds_sum{stage="write"}': 2.625,
                },
            ),
        }
        seen_ports = defaultdict(int)
        counter = 'hourwing_operation_seconds_count{stage="verify_routing"}'
        samples, results = [], []
        state = {"nodes": [{"active_series": capacity.COHORT}]}
        delays = iter([0, 0, 5.00001, 0])

        def scrape_metrics(port):
            # Warmups and then timed work must drain before each snapshot.
            self.assertTrue(all(result.called for result in results))
            status.assert_not_called()
            samples.append((port, clock.now - start, send.call_count, read.call_count))
            clock.pause(1)
            phase = seen_ports[port]
            seen_ports[port] += 1
            return {**metrics, **node_metrics[port][phase], counter: port * (11 if read.call_count else 10)}

        def write(*args):
            clock.pause(next(delays))
            return (1, 0, 0, 1)

        def submit(fn, *args):
            result = Mock(return_value=fn(*args))
            results.append(result)
            return SimpleNamespace(result=result)

        pool = SimpleNamespace(submit=submit)
        with (capacity_receipt() as (cluster, receipt),
              patch.object(capacity, "time", clock),
              patch.object(capacity, "ThreadPoolExecutor", side_effect=lambda _: contextlib.nullcontext(pool)),
              patch.object(capacity, "swap_mib", return_value=0),
              patch.object(capacity, "sys", platform="test"),
              patch.object(capacity.shutil, "disk_usage", return_value=Mock(free=2**40)),
              patch.object(capacity.latency, "rss_bytes", side_effect=lambda pid: pid * capacity.MIB),
              patch.object(capacity.latency, "metrics", side_effect=scrape_metrics) as scrape,
              patch.object(capacity.mixed, "batches", return_value=[[]]),
              patch.object(capacity.mixed, "pause", side_effect=lambda due: clock.pause(due - clock.now)),
              patch.object(capacity.mixed, "read", return_value=("single", 1, None)) as read,
              patch.object(capacity, "write", side_effect=write) as send,
              patch.object(capacity.online, "status", return_value=state) as status,
              patch.object(capacity.online, "ready", return_value=True),
              patch.object(capacity.online, "verify_replicas", return_value=64),
              patch.object(capacity.online, "verify_history", return_value=4 * capacity.COHORT) as verify,
              self.assertRaisesRegex(SystemExit, "write deadline missed")):
            capacity.main(["hourwing", "--out", "receipt.json", "--batch", str(capacity.COHORT)])
        report = receipt()
        self.assertTrue(report["completed"])
        self.assertFalse(report["passed"])
        self.assertEqual(report["failure_reasons"], ["write deadline missed"])
        self.assertEqual(samples, [(port, i, 2, 0) for i, port in enumerate(ports)] +
                         [(port, len(ports) + 10 + i, 4, 20) for i, port in enumerate(ports)])
        self.assertEqual([s[counter] for s in report["storage_metrics"]], [11 * p for p in ports])
        self.assertEqual([s[counter] for s in report["timed_metric_deltas"]], ports)
        for delta in report["timed_metric_deltas"]:
            self.assertNotIn("hourwing_memory_target_bytes", delta)
        self.assertEqual([c.args[-1] for c in send.call_args_list], [start, start, epoch, epoch + 5])
        self.assertEqual([c.args[-1] - epoch for c in read.call_args_list], [i / 2 for i in range(20)])
        self.assertEqual((verify.call_count, scrape.call_count, cluster.stop.call_count), (2, 6, 2))
        self.assertEqual([c.args for c in scrape.call_args_list],
                         [(11,), (12,), (13,), (11,), (12,), (13,)])
        self.assertEqual([m["hourwing_storage_slow_syncs_total"] for m in report["storage_metrics"]],
                         [12.0, 25.0, 38.0])
        self.assertEqual(report["timed_metric_deltas"], [
            {
                counter: 11,
                "hourwing_identity_page_failures_total": 0,
                "hourwing_series_bounds_failures_total": 0,
                "hourwing_storage_slow_syncs_total": 2.0,
                'hourwing_operation_seconds_count{stage="write"}': 13.0,
                'hourwing_operation_seconds_sum{stage="write"}': 0.5,
            },
            {
                "hourwing_identity_page_failures_total": 0,
                "hourwing_series_bounds_failures_total": 0,
                counter: 12,
                "hourwing_storage_slow_syncs_total": 5.0,
                'hourwing_operation_seconds_count{stage="write"}': 19.0,
                'hourwing_operation_seconds_sum{stage="write"}': 1.25,
            },
            {
                "hourwing_identity_page_failures_total": 0,
                "hourwing_series_bounds_failures_total": 0,
                counter: 13,
                "hourwing_storage_slow_syncs_total": 8.0,
                'hourwing_operation_seconds_count{stage="write"}': 29.0,
                'hourwing_operation_seconds_sum{stage="write"}': 2.25,
            },
        ])
        self.assertEqual(report["ack_samples_s"], capacity.COHORT // 5)
        self.assertGreater(report["waves"][2]["lag_ms"], 0)
        self.assertEqual(report["waves"][3]["lag_ms"], 0)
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

    def test_churn_latency_distinguishes_scheduled_time_from_http(self):
        with (patch.object(churn, "time") as timer,
              patch.object(churn.mixed.wire, "write_payload", list),
              patch.object(churn.latency, "post", return_value=(204, b"")) as send):
            timer.monotonic.side_effect = [1.125, 1.375]
            result = churn.write_batch(1000, range(2), 1, 90, 0, 2, 1.0)
        self.assertEqual(result, (2, 375, 250))
        self.assertEqual(send.call_count, 1)
        self.assertEqual([row[0]["pod"] for row in send.call_args.args[2]], ["0", "0"])

    def test_pod_mismatch_fails_the_history_audit(self):
        row = dict(metric=churn.labels(1, 2, 1), timestamps=[1000], values=[1])
        with self.assertRaisesRegex(RuntimeError, "unexpected labels"):
            churn.verify_group(json.dumps(row), 1, 2, 2, 2, {0: [(1000, 0)]}, series_per_pod=2)

    def test_new_ids_share_one_deadline_with_the_hot_ids(self):
        args = options("--series", "90", "--cold-per-period", "10", "--period", "5",
                       "--rounds", "8", "--batch", "10")
        report = churn.new_report(args)
        clock = Clock()
        writers = Mock()
        writers.submit.return_value.result.return_value = (10, 8, 5)
        guard = SimpleNamespace(cluster=Mock(http={1: 1}), pause=clock.pause, sample=lambda: [1])
        start = clock.monotonic()
        with (patch.object(churn, "time", clock), contextlib.redirect_stdout(io.StringIO()),
              patch.object(churn.latency, "metrics", return_value=dict.fromkeys(capacity.REQUIRED_METRICS, 0))):
            churn.timed_churn(args, report, guard, writers)
        self.assertEqual(clock.monotonic() - start, 40)
        self.assertEqual(report["unique_ids"], 180)
        self.assertEqual(report["planned_points"], 910)
        self.assertEqual(report["acknowledged_points"], 800)
        self.assertEqual(report["timed_writes"], {
            "count": 80, "scheduled_to_ack": {"p50_ms": 8, "p99_ms": 8},
            "http": {"p50_ms": 5, "p99_ms": 5}})
        self.assertEqual(report["waves"][-1]["first"], 160)
        self.assertEqual([churn.history_block(i, 90, 10) for i in (89, 90, 99, 100, 179)],
                         [0, 1, 1, 2, 9])
        self.assertTrue(report["within_deadlines"])

    def test_dashboard_opt_in(self):
        cold = ["--cold-per-period", "2"]
        for extra in ([], cold):
            self.assertEqual(churn.new_report(options(*extra)),
                             churn.new_report(options(*extra, "--dashboard-qps", "0")))
            self.assertNotIn("dashboard_qps", churn.new_report(options(*extra)))
        for extra in ([], cold + ["--period", "4"], cold + ["--rounds", "2"],
                      cold + ["--dashboard-qps", "-1"], cold + ["--dashboard-qps", "21"]):
            with self.subTest(extra=extra), contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                options("--dashboard-qps", "1", *extra)

    def test_dashboard_queued_reads_keep_their_wave_and_drain_after_error(self):
        clock = Clock()
        epoch = int(clock.now)
        guard = SimpleNamespace(cluster=Mock(http={1: 11, 2: 12, 3: 13}), pause=clock.pause, sample=lambda: [1])
        writers = Mock()
        writers.submit.side_effect = lambda fn, port, ids, *rest: Mock(result=lambda: (len(ids), 0, 0))
        # Defer every read until collection. Later writes must not change the
        # query timestamp, expected value or origin of the latency measurement.
        readers = Mock()
        readers.submit.side_effect = lambda fn, *args: SimpleNamespace(result=lambda: fn(*args))
        cold = (3, epoch - 4 * churn.GAP, 16)
        hot1, rate1 = (1, epoch - 15, 27), (None, epoch - 15, 0.27)
        hot2, rate2 = (2, epoch - 10, 54), (None, epoch - 10, 0.53)
        targets = [hot1, rate1, cold, hot1, rate1, cold, hot2, rate2, cold, hot2]
        for extra in ([], ["--reuse-cold-ids"]):
            args = options("--series", "3", "--cold-per-period", "2", "--rounds", "4",
                           "--dashboard-qps", "1", *extra)
            report = churn.new_report(args)
            clock.now = epoch
            replies, paths = [], []
            for index, stamp, value in targets:
                expr = f"sum(rate({churn.METRIC}[5m]))" if index is None else f'{churn.METRIC}{{id="{index}"}}'
                paths.append({"query": [expr], "time": [str(stamp)]})
                row = dict(metric={} if index is None else churn.labels(index, 1), value=[stamp, str(value)])
                replies.append((200, json.dumps(dict(status="success", data=dict(resultType="vector", result=[row])))))
            if extra:
                replies[0] = (503, b"busy")
            metrics = dict.fromkeys(capacity.REQUIRED_METRICS, 0)
            metrics["hourwing_memory_target_bytes"] = args.node_target_mib * capacity.MIB
            with (patch.object(churn, "time", clock), contextlib.redirect_stdout(io.StringIO()),
                  patch.object(churn, "ThreadPoolExecutor", return_value=contextlib.nullcontext(readers)) as pool,
                  patch.object(churn.latency, "metrics", return_value=metrics),
                  patch.object(churn.latency, "get", side_effect=replies) as get):
                churn.timed_churn(args, report, guard, writers)
            pool.assert_called_once_with(4)
            self.assertEqual(clock.now, epoch + 20)
            self.assertTrue(report["within_deadlines"])
            urls = [urlsplit(call.args[1]) for call in get.call_args_list]
            self.assertEqual([url.path for url in urls], [churn.mixed.API + "/query"] * 10)
            self.assertEqual([parse_qs(url.query) for url in urls], paths)
            dashboard = report["dashboard"]
            self.assertEqual((dashboard["count"], dashboard["planned"]), (10, 10))
            self.assertEqual(dashboard["panels"], {
                "hot": dict(count=4, p50_ms=4000, p99_ms=10000),
                "rate": dict(count=3, p50_ms=6000, p99_ms=9000),
                "cold": dict(count=3, p50_ms=5000, p99_ms=8000)})
            self.assertEqual(len(dashboard["errors"]), len(extra))
            if extra:
                self.assertIn("HTTP 503", dashboard["errors"][0])
            report["completed"] = True
            capacity.finish_report(report)
            self.assertEqual(report["passed"], not extra)

    def test_dashboard_drains_previous_reads_but_never_queries_a_partial_wave(self):
        args = options("--series", "3", "--cold-per-period", "2", "--rounds", "4", "--dashboard-qps", "1")
        report = churn.new_report(args)
        clock = Clock()
        guard = SimpleNamespace(cluster=Mock(http={1: 11}), pause=clock.pause, sample=lambda: [1])
        writers, readers = Mock(), Mock()
        writers.submit.return_value.result.side_effect = [(n, 0, 0) for n in (3, 2, 3, 2, 2)]
        readers.submit.side_effect = lambda fn, *args: SimpleNamespace(result=lambda: fn(*args))
        with (patch.object(churn, "time", clock), contextlib.redirect_stdout(io.StringIO()),
              patch.object(churn, "ThreadPoolExecutor", return_value=contextlib.nullcontext(readers)),
              patch.object(churn.latency, "metrics", return_value=dict.fromkeys(capacity.REQUIRED_METRICS, 0)),
              patch.object(churn.latency, "get", side_effect=TimeoutError) as get,
              self.assertRaisesRegex(RuntimeError, "incomplete wave")):
            churn.timed_churn(args, report, guard, writers)
        self.assertEqual(get.call_count, 5)
        self.assertEqual(report["dashboard"]["planned"], 10)
        self.assertEqual(len(report["dashboard"]["errors"]), 5)

    def test_dashboard_rate_when_first_sample_leaves_window(self):
        # Three IDs starting at 0, 1, 2 with a counter increment of 30 per scrape.
        waves = [dict(seconds=1000), dict(seconds=1, value_base=15), dict(value_base=30), {}]
        report = dict(series=3, groups=1, waves=waves)
        for step in range(2, 62):
            waves.extend([dict(seconds=1000 + step * 5, value_base=step * 30), {}])
            rate = churn.dashboard_panels(report)[1][-1]
            self.assertEqual(rate, (3 * step * 30 + 3) / 300 if step < 60 else 18)

    def test_dashboard_rejects_missing_duplicate_and_wrong_points_without_retry(self):
        row = dict(metric=churn.labels(0, 1), value=[100, "42"])
        for rows in ([], [row, row], [dict(row, metric=churn.labels(1, 1))],
                     [dict(row, value=[99, "42"])], [dict(row, value=[100, "41"])],
                     [dict(row, value=[100, "NaN"])], [dict(row, value=[100])]):
            body = json.dumps(dict(status="success", data=dict(resultType="vector", result=rows)))
            with self.subTest(rows=rows), patch.object(churn.latency, "get", return_value=(200, body)) as get:
                _, _, error = churn.dashboard_read(Mock(), 11, 0, "hot", "metric", 100, row["metric"], 42)
                self.assertTrue(error)
                get.assert_called_once()

    def test_alternating_sets(self):
        default = churn.new_report(options())
        self.assertFalse(default["reuse_cold_ids"])
        self.assertEqual((default["planned_points"], default["unique_ids"], default["groups"]),
                         (1_801_000, 901_000, 91))
        waves = list(churn.churn_waves(7, 3, 100_000))
        self.assertEqual([w.kind for w in waves], ["hot", "cold"] * 3)
        self.assertEqual([w.first for w in waves], [0, 7, 0, 14, 0, 21])
        for hot, cold in zip(waves[::2], waves[1::2]):
            self.assertLess(100_000 - hot.seconds, churn.WINDOW)
            self.assertGreater(100_000 - cold.seconds, churn.WINDOW + churn.BUCKET)
        self.assertGreater(waves[3].seconds - waves[1].seconds, churn.WINDOW)

    def offline_round_trip(self, args, mutate=None, missing_replica=False):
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
                    row = dict(metric=dict(key), timestamps=list(timestamps), values=list(values))
                    if mutate:
                        mutate(row, report)
                    rows.append(json.dumps(row))
            return 200, "\n".join(rows).encode()

        def metrics(port):
            active = sum(max(t for t, _ in points) / 1000 + 7200 > clock.time()
                         for points in storage.values())
            entries = len(storage) if port < 3 else 0
            if missing_replica and port == 2:
                entries -= 1
            return {**dict.fromkeys(capacity.REQUIRED_METRICS, 0),
                    "hourwing_memory_target_bytes": args.node_target_mib * capacity.MIB,
                    "hourwing_active_series": active if port == 1 else 0,
                    "hourwing_series_directory_entries": entries,
                    "hourwing_tablet_maintenance_failed": 0}

        with (patch.object(churn, "time", clock), patch.object(churn, "Guard", return_value=guard),
              patch.object(churn, "wait_ready"),
              patch.object(churn.online, "verify_replicas", return_value=64) as verify,
              patch.object(churn.mixed.wire, "write_payload", list),
              patch.object(churn.latency, "post", post), patch.object(churn.latency, "get", get),
              patch.object(churn.latency, "metrics", metrics), contextlib.redirect_stdout(io.StringIO())):
            churn.run(args, cluster, report)
        self.assertEqual(verify.call_count, 4)
        self.assertEqual([call.args[0] for call in cluster.launch.call_args_list], [True, False, False])
        self.assertEqual(cluster.stop.call_count, 3)
        self.assertNotIn("invalid_metrics", report)
        return report, storage, sizes

    def test_round_trip_with_partial_batches_and_two_restarts(self):
        args = options("--series", "5", "--batch", "3", "--rounds", "2", "--writers", "1")
        report, storage, sizes = self.offline_round_trip(args)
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

    def test_pod_labels_and_batch_timings_cover_only_scheduled_writes(self):
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
            options("--series-per-pod", "0")
        self.assertNotIn("pod", churn.labels(3, 2))
        for extra in ([], ["--reuse-cold-ids"]):
            args = options("--series", "8", "--cold-per-period", "4", "--rounds", "8",
                           "--series-per-pod", "4", "--batch", "3", "--writers", "1", *extra)
            report, storage, _ = self.offline_round_trip(args)
            self.assertEqual(report["timed_writes"]["count"], 8 * (3 + 2))
            for key in storage:
                row = dict(key)
                self.assertEqual(row["pod"], str(int(row["id"]) // 4))
            for name in ("live", "restarted", "late_live", "late_restarted"):
                self.assertTrue(report["stages"][name]["completed"])

    def test_reuse_matches_fresh_schedule_values_and_four_audits(self):
        flags = ("--series", "7", "--cold-per-period", "3", "--rounds", "8",
                 "--period", "5", "--batch", "2", "--writers", "1")
        fresh, original, sizes = self.offline_round_trip(options(*flags))
        fixed, storage, fixed_sizes = self.offline_round_trip(options(*flags, "--reuse-cold-ids"))
        self.assertFalse(fresh["reuse_cold_ids"])
        self.assertTrue(fixed["reuse_cold_ids"])
        self.assertEqual((len(original), len(storage)), (34, 13))
        self.assertEqual(fixed["unique_ids"], 13)
        self.assertEqual(fixed_sizes, sizes)
        self.assertEqual(fixed["ack_samples_s"], 2)
        self.assertTrue(fixed["within_deadlines"])
        self.assertTrue(fixed["memory"]["plateau"])
        self.assertIn("tail_slope_mib_per_10k_cold_ids", fresh["memory"])
        self.assertNotIn("tail_slope_mib_per_10k_cold_ids", fixed["memory"])
        self.assertIn("tail_slope_mib_per_round", fixed["memory"])

        def timeline(report):
            return [(w["kind"], w["count"], w["seconds"], w["value_base"] + w["first"],
                     w["elapsed_s"], w.get("lag_ms"), w.get("start_lag_ms")) for w in report["waves"]]

        self.assertEqual(timeline(fixed), timeline(fresh))
        self.assertEqual([w["first"] for w in fixed["waves"]], [0, 7] * 8 + [10, 0, 7])
        self.assertEqual([w["first"] for w in fresh["waves"] if w["kind"] == "cold"],
                         list(range(7, 31, 3)))
        self.assertEqual(fixed["planned_points"], 93)
        self.assertEqual(fixed["acknowledged_points"], 93)
        for name, count in (("live", 83), ("restarted", 83), ("late_live", 93), ("late_restarted", 93)):
            audit = fixed["stages"][name]
            self.assertEqual(audit["verified_points"], count)
            self.assertEqual(audit["pairs"], 64)
            self.assertEqual(audit["directory"], [13, 13, 0])
            self.assertEqual(audit["active"], [7, 0, 0])
        expiry = fixed["stages"]["expiry"]
        self.assertEqual([sum(expiry[k]) for k in ("baseline", "before", "after")], [7, 10, 7])
        cold_times = [int(Clock.now) - i * churn.GAP for i in range(8, 0, -1)]
        for key, points in storage.items():
            index = int(dict(key)["id"])
            times = [stamp // 1000 for stamp, _ in points]
            if 7 <= index < 10:
                self.assertEqual(times, cold_times + [cold_times[0] - 1])
            elif index >= 10:
                self.assertEqual(times, [expiry["expires_unix_s"] - churn.WINDOW])

    def test_reuse_rejects_missing_or_repeated_middle_point_and_cross_group_rows(self):
        args = options("--series", "7", "--cold-per-period", "3", "--reuse-cold-ids",
                       "--rounds", "4", "--writers", "1")
        for stage, fault in (("live", "missing"), ("restarted", "duplicate"),
                             ("late_live", "wrong_group"), ("late_restarted", "missing")):
            def corrupt(row, report, stage=stage, fault=fault):
                if stage not in report["stages"] or row["metric"]["id"] != "7":
                    return
                if fault == "wrong_group":
                    row["metric"] = churn.labels(8, report["groups"])
                else:
                    for column in ("timestamps", "values"):
                        if fault == "missing":
                            row[column].pop(2)
                        else:
                            row[column][2] = row[column][1]

            reason = "unexpected labels" if fault == "wrong_group" else "wrong raw history for ID 7"
            with self.subTest(stage=stage), self.assertRaisesRegex(RuntimeError, reason):
                self.offline_round_trip(args, mutate=corrupt)
        with self.assertRaisesRegex(RuntimeError, "cardinality or maintenance failure in live"):
            self.offline_round_trip(args, missing_replica=True)

    def test_reuse_rejects_overlapping_cohorts_and_colliding_expected_timestamps(self):
        args = options("--series", "3", "--cold-per-period", "3", "--reuse-cold-ids",
                       "--rounds", "2", "--writers", "1")
        report, _, _ = self.offline_round_trip(args)
        waves = report["waves"]
        with patch.object(churn.latency, "get") as export:
            for wave, wrong_first in ((1, 0), (4, 3), (5, 3), (6, 6)):
                with (self.subTest(wave=wave), patch.dict(waves[wave], first=wrong_first),
                      self.assertRaisesRegex(RuntimeError, "unexpected ID block")):
                    churn.verify_history([1], report)
            with (patch.dict(waves[3], seconds=waves[1]["seconds"]),
                  self.assertRaisesRegex(RuntimeError, "duplicate sample timestamp")):
                churn.verify_history([1], report)
            export.assert_not_called()

    def test_export_group_bound_includes_late_and_expired_points_in_both_runs(self):
        # 40,000 points average 20,000 across two groups. Repeated IDs
        # concentrate 20,005 in group zero of the fixed-ID run.
        for extra in ([], ["--reuse-cold-ids"]):
            args = options("--series", "4010", "--cold-per-period", "391", "--rounds", "8", *extra)
            report = churn.new_report(args)
            self.assertEqual(report["planned_points"], 40_000)
            self.assertEqual(report["groups"], 3)
            waves = list(churn.churn_waves(4010, 8, 0, 391, args.reuse_cold_ids))
            waves.append(churn.Wave("expiry", report["unique_ids"] - 391, 391, 0))
            waves.extend(churn.late_waves(4010, -8 * churn.GAP, 391))
            counts = [0] * report["groups"]
            for wave in waves:
                for index in range(wave.first, wave.first + wave.count):
                    counts[index % len(counts)] += 1
            self.assertEqual(sum(counts), 40_000)
            self.assertLessEqual(max(counts), 20_000)

    def test_reuse_keeps_the_fresh_run_quota_and_safety_limits(self):
        flags = ("--series", "1000000", "--cold-per-period", "1000000", "--rounds", "8")
        fresh = churn.new_report(options(*flags))
        fixed = churn.new_report(options(*flags, "--reuse-cold-ids"))
        self.assertEqual(fixed["unique_ids"], 2_001_000)
        self.assertEqual(fixed["tenant_cap_per_primary"], 9_001_000)
        for field in ("groups", "planned_points", "tenant_cap_per_primary", "node_target_mib",
                      "rss_mib", "reserve_disk_mib", "swap_growth_mib", "plateau_mib"):
            self.assertEqual(fixed[field], fresh[field])
        with self.assertRaisesRegex(ValueError, "float64"):
            churn.new_report(options("--series", "1000000000000", "--cold-per-period", "1000000000000",
                                     "--rounds", "256", "--reuse-cold-ids"))
        for extra in ([], ["--cold-per-period", "0"], ["--cold-per-period", "11"],
                      ["--cold-per-period", "1", "--rss-mib", "0"]):
            with self.subTest(extra=extra), contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                options("--series", "10", "--reuse-cold-ids", *extra)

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
            return 1, 1000, 1000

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
        for extra in ([], ["--cold-per-period", "10", "--reuse-cold-ids"]):
            with self.subTest(extra=extra):
                self.check_guard_failure(options("--rss-mib", "2", *extra))

    def check_guard_failure(self, args):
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

    def test_guard_shutdown_reaps_each_node_without_signalling_twice(self):
        cluster = object.__new__(churn.latency.Cluster)
        cluster.work = MagicMock()
        cluster.cpu_seconds = {}
        processes = [Mock() for _ in range(3)]
        cluster.procs = dict(enumerate(processes, 1))
        guard = SimpleNamespace(cluster=cluster, error=None, sample=lambda: [],
                                monitoring=contextlib.nullcontext)
        usage = SimpleNamespace(ru_maxrss=42, ru_utime=3, ru_stime=2)
        report = churn.new_report(options())
        with (patch.object(cluster, "launch"), patch.object(churn, "wait_ready"),
              patch.object(churn.latency, "reap", return_value=(0, usage)) as reap,
              contextlib.redirect_stdout(io.StringIO()),
              self.assertRaisesRegex(RuntimeError, "resource guard")):
            with churn.running(report, guard, "fresh"):
                guard.error = RuntimeError("resource guard")
                for proc in processes:
                    proc.terminate()
                raise guard.error
        self.assertEqual([item.args[0] for item in reap.call_args_list], processes)
        for proc in processes:
            proc.terminate.assert_called_once()
        self.assertEqual(cluster.cpu_seconds, {"1": 5, "2": 5, "3": 5})
        self.assertTrue(report["stages"]["fresh_stop"]["completed"])
        self.assertNotIn("stop_error", report)

    def test_failed_shutdown_preserves_original_error(self):
        proc = Mock()
        proc.poll.return_value = None
        cluster = Mock(procs={1: proc})
        cluster.stop.side_effect = RuntimeError("failed stop")
        guard = SimpleNamespace(cluster=cluster, error=None, sample=lambda: [], monitoring=contextlib.nullcontext)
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
        for flag, value in (("--node-target-mib", "0"), ("--reserve-disk-mib", "0"), ("--swap-growth-mib", "-1"),
                            ("--plateau-mib", "1e309"), ("--plateau-mib", "-0.1"),
                            ("--rss-mib", "0"), ("--period", "nan"), ("--period", "900"),
                            ("--writers", "9"), ("--batch", "20001"), ("--rounds", "0")):
            with self.subTest(flag=flag), contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                options(flag, value)


if __name__ == "__main__":
    unittest.main()
