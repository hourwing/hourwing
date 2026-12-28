"""Offline collect and compare regressions. No real time, subprocesses or sockets."""
from contextlib import redirect_stderr, redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import struct
import subprocess
import tempfile
import threading
import unittest
from unittest.mock import patch

import capacity_external as external
import scale_throughput as scale
import test_capacity_external as fixtures


LEVELS = (1, 10, 17)
WAVES = 2
ROUNDS = 1 + WAVES * sum(LEVELS)
SERIES = 13
WIDTH = 7
START = 1700000000000
URLS = [f"http://192.0.2.{i}:8428" for i in range(1, 7)]
SCRAPES = [1] + [n for n in LEVELS for _ in range(WAVES)]
FIRST = [sum(SCRAPES[:i]) for i in range(len(SCRAPES))]


def corpus(root):
    m = fixtures.corpus(root)
    payload = struct.pack("<I", 1) + b"x"
    (root / "payloads.bin").write_bytes(payload * WIDTH * ROUNDS)
    (root / "index.bin").write_bytes(b"".join(
        struct.pack("<QII", i * len(payload), 1, size)
        for i, size in enumerate(([2] * 6 + [1]) * ROUNDS)))
    m.update(series_per_metric=SERIES, active_series=SERIES, unique_series=SERIES,
             rounds=ROUNDS, end_ms=START + 15000 * (ROUNDS - 1), requests_per_round=WIDTH,
             requests=WIDTH * ROUNDS, total_samples=SERIES * ROUNDS,
             payload_file_bytes=len(payload) * WIDTH * ROUNDS,
             payloads_sha256=external.bench.sha256_file(root / "payloads.bin"))
    (root / "manifest.json").write_text(json.dumps(m))
    return m


def status(count, node, written):
    state = fixtures.status(node, written)
    ids = list(range(1, count + 1))
    state["raft"].update(storage_nodes=ids, learners=ids[3:])
    state["allocator"] = "system"
    for i, tablet in enumerate(state["tablets"]):
        tablet.update(primary_node=i % count + 1, secondary_node=(i + 1) % count + 1)
    template = state["nodes"][0]
    state["nodes"] = [
        dict(template, node_id=i, pid=i + 10, peer_addr=f"192.0.2.{i}:9001",
             host=dict(vcpus=8, memory_total_bytes=2**34, arch="x86_64"),
             retention_period_ms=None, active_series=SERIES if i == 1 and written else 0,
             primary_tablets=sum(t["primary_node"] == i for t in state["tablets"]),
             secondary_tablets=sum(t["secondary_node"] == i for t in state["tablets"]))
        for i in ids]
    state["summary"]["total_active_series"] = SERIES if written else 0
    if written:
        state["summary"]["active_series_by_route"][0]["active_series"] = SERIES
    return state


def export():
    labels = fixtures.export_rows()[0]["metric"]
    return [dict(metric=dict(labels, series_id=str(i)), timestamps=[START + 15000 * k for k in range(ROUNDS)],
                 values=[external.bench.expected_value(1, 0, 0, i, 0, 1, k, None) for k in range(ROUNDS)])
            for i in range(SERIES)]


class Clock:
    now = 0

    def monotonic_ns(self):
        return self.now

    def sleep(self, seconds):
        self.now += round(seconds * 1e9)


def timing(p99):
    return dict(p50=1.0, p90=2.0, p99=p99, max=30.0)


class ScaleThroughput(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.binary = self.root / "loadgen"
        self.binary.write_bytes(b"offline")
        self.manifest = corpus(self.root)
        self.points = export()
        self.clock = Clock()
        self.launched = threading.Barrier(2, timeout=5)
        self.mutate_state = lambda data: None
        self.mutate_result = lambda command, index, data: 0
        self.paths = []
        self.calls = []
        for obj, key, value in ((external.http.client, "HTTPConnection", self.forbidden),
                                (external, "get", self.get), (external.bench.ql, "get", self.get),
                                (subprocess, "run", self.run_client), (scale, "time", self.clock)):
            p = patch.object(obj, key, value)
            p.start()
            self.addCleanup(p.stop)

    def forbidden(self, *args, **kwargs):
        self.fail("no network or loadgen in offline comparison")

    def get(self, url, path, timeout=10):
        self.calls.append(path)
        node = self.urls.index(url) + 1
        if path == "/-/ready":
            return 200, b"ready"
        if path == "/api/v1/status/cluster":
            data = status(len(self.urls), node, self.exported)
            self.mutate_state(data)
            return 200, json.dumps(dict(status="success", data=data)).encode()
        if path == "/metrics":
            values = dict.fromkeys(external.bench.cap.REQUIRED_METRICS, 0)
            values["hourwing_memory_target_bytes"] = 2**30
            return 200, "".join(f"{k} {v}\n" for k, v in values.items()).encode()
        self.assertTrue(path.startswith("/r/large/api/v1/export?"))
        self.exported = True
        return 200, b"\n".join(json.dumps(row).encode() for row in self.points)

    def run_client(self, argv, **kwargs):
        self.calls.append(argv)
        flags = dict(zip(argv[2::2], argv[3::2]))
        self.assertTrue(kwargs["capture_output"])
        self.assertEqual(flags["--timeout"], "30")
        if argv[1] == "replay":
            index = FIRST.index(int(flags["--first-request"]) // WIDTH)
            rounds = SCRAPES[index]
            samples, requests = SERIES * rounds, WIDTH * rounds
            targets = [u + "/r/large/api/v1/write" for u in self.urls]
            self.assertEqual(flags["--urls"], ",".join(targets))
            self.assertEqual(flags["--max-retries"], "0")
            self.assertEqual(flags["--order"], "shards")
            self.assertEqual(int(flags["--requests"]), requests)
            self.assertEqual(float(flags["--rate"]), samples / 4)
            data = fixtures.replay(self.manifest)
            data.update(urls=targets, first_request=FIRST[index] * WIDTH, requests_planned=requests,
                        samples_planned=samples, requests_ok=requests, status_counts={"204": requests},
                        acked_samples=samples, rate_target_samples_per_s=samples / 4,
                        acked_samples_per_s=round(samples / 3.995), wall_seconds=3.995,
                        max_pacing_lag_ms=2.0, started_at_unix_ms=START + index * 4500,
                        finished_at_unix_ms=START + index * 4500 + 4050,
                        duration_limit_s=None, preload={"done": False},
                        latency_ms=dict(timing(21 if len(self.urls) == 3 and rounds >= 10 else 10),
                                        count=requests))
            sizes = [2] * 6 + [1]
            data["route_acks"] = {
                url: dict(requests_ok=len(sizes[i::len(targets)]) * rounds,
                          acked_samples=sum(sizes[i::len(targets)]) * rounds)
                for i, url in enumerate(targets)}
        else:
            self.assertEqual(argv[1], "query")
            self.assertEqual(flags["--url"], URLS[0])
            self.assertEqual(flags["--check-results"], "exact")
            spec = json.loads(Path(flags["--queries"]).read_text())
            tip = float(spec["params"]["time"])
            index = FIRST.index(1 + int((tip - START / 1000) / 15))
            self.assertEqual(spec["name"], fixtures.NAME)
            self.assertEqual(spec["path"], "/r/large/api/v1/query")
            data = fixtures.query(URLS[0])
            data.update(duration_s=4.0, started_unix_ms=START + index * 4500, wall_s=3.51,
                        max_schedule_lag_ms=1.0, concurrency=64)
            entry = data["queries"][fixtures.NAME]
            for cell in (entry, data["overall"]):
                cell.update(requests=8, results_checked=8, statuses={"200": 8}, latency_ms=timing(8))
            entry["reference"]["result"][0]["value"] = [tip, str(SERIES)]
            entry["first_result"]["sha256"] = external.bench.result_digest(entry["reference"])
        if index:
            self.launched.wait()  # Both clients took their start timestamp before simulated completion.
        self.clock.now = index * 4_500_000_000 + (4_100_000_000 if index else 4_500_000_000)
        code = self.mutate_result(argv[1], index, data)
        return subprocess.CompletedProcess(argv, code, json.dumps(data).encode(), b"private-stderr")

    def invoke(self, argv, failure=False):
        out = self.root / f"result-{len(self.paths)}.json"
        self.paths.append(out)
        console = StringIO()
        with redirect_stdout(console), redirect_stderr(console):
            if failure:
                with self.assertRaises(SystemExit) as exc:
                    scale.main([*argv, "--out", str(out)])
                self.assertNotEqual(exc.exception.code, 0)
                console.write(str(exc.exception))
            else:
                scale.main([*argv, "--out", str(out)])
        text = out.read_text()
        for secret in ("private-", "http://", "192.0.2.", self.root.name):
            self.assertNotIn(secret, console.getvalue() + text)
        result = json.loads(text)
        self.assertIs(result["gate_evaluated"], False)
        self.assertNotIn("passed", result)
        return result

    def collect(self, count, bad_stage=None, omit=False):
        self.urls, self.exported, self.clock.now = URLS[:count], False, 0
        argv = ["collect", "--nodes", str(count), "--independent-hosts", "--cluster", "private-cluster",
                "--release", "0.1.0", "--profile-sha256", "d" * 64, "--loadgen", str(self.binary),
                "--dataset", str(self.root), "--waves", str(WAVES), "--writers", "4", "--qps", "2",
                "--duration-s", "4", "--max-lag-ms", "500", "--write-p99-ms", "20",
                "--read-p99-ms", "10", "--levels", *map(str, LEVELS)]
        for i in range(count - int(omit), 0, -1):
            argv.extend(["--endpoint", f"{i}={URLS[i-1]}"])
        report = self.invoke(argv, bad_stage is not None)
        self.assertEqual(report["stage"], bad_stage or "done")
        self.assertIs(report["completed"], bad_stage is None)
        return report

    def compare(self, three, six, expected):
        paths = [self.root / name for name in ("three", "six")]
        for path, data in zip(paths, (three, six)):
            path.write_text(json.dumps(data))
        with patch.object(external, "get", self.forbidden), patch.object(subprocess, "run", self.forbidden):
            result = self.invoke(["compare", "--three", str(paths[0]), "--six", str(paths[1])],
                                 expected != "lower_bound_meets_minimum")
        self.assertIs(result["completed"], expected is not None)
        self.assertEqual(result.get("evidence"), expected)
        return result

    def test_real_cli_pairs_six_learner_layout_ack_slices_and_exact_threshold(self):
        three, six = self.collect(3), self.collect(6)
        self.assertEqual(six["postflight"]["learners"], [4, 5, 6])
        self.assertEqual(six["verified_points"], SERIES * ROUNDS)
        self.assertEqual(len(six["rows"]), WAVES * len(LEVELS))
        self.assertEqual([n["acked_samples"] for n in six["rows"][0]["write"]["nodes"].values()],
                         [3, 2, 2, 2, 2, 2])
        self.assertFalse(three["rows"][2]["within_latency"])
        result = self.compare(three, six, "lower_bound_meets_minimum")
        self.assertEqual(result["ratio_lower"], 1.7)
        self.assertIsNone(result["ratio_upper"])
        self.assertEqual(result["six"]["lower_samples_per_s"], SERIES * 17 / 4.5)
        self.assertEqual(result["minimum"], 1.7)

    def test_preflight_rejects_incomplete_or_shared_topology_before_writes(self):
        with self.assertRaises(external.Failure):
            external.endpoints([f"{i}={url}" for i, url in enumerate(URLS, 1)])
        self.collect(6, "configuration", omit=True)
        self.assertFalse(self.calls)
        for change in (lambda s: s["raft"].update(learners=[4, 5]),
                       lambda s: s["raft"].update(applied_voter_configs=[[1, 2, 3, 4]]),
                       lambda s: s.update(replication_factor=1),
                       lambda s: s["nodes"][5].update(peer_addr="192.0.2.1:9100"),
                       lambda s: s["nodes"][5].update(healthy=False),
                       lambda s: s["nodes"][5]["build"].update(release="0.2.0"),
                       lambda s: s["nodes"][5]["host"].update(vcpus=16),
                       lambda s: s["tablets"][5].update(secondary_caught_up=False)):
            self.mutate_state = change
            self.collect(6, "preflight")
        self.assertFalse(any(isinstance(c, list) for c in self.calls))

    def test_partial_ack_nonzero_exit_preserves_raw_failed_window_without_leaking(self):
        def fail(command, index, data):
            if command == "replay" and index == 3:
                data.update(complete=False, requests_err=1, acked_samples=129, first_errors=["private-error"])
                return 1
            return 0
        self.mutate_result = fail
        result = self.collect(3, "windows")
        self.assertEqual(len(result["rows"]), 3)
        last = result["rows"][-1]["write"]
        self.assertEqual((last["exit_code"], last["requests_err"], last["acked_samples"]), (1, 1, 129))
        self.assertIn("results_checked", result["rows"][-1]["read"])
        self.compare(result, self.collect(6, "windows"), None)

    def test_timeout_and_read_mismatch_cannot_supply_upper_bound(self):
        def fail(command, index, data):
            if command == "query":
                raise subprocess.TimeoutExpired(["private-argv"], 30)
            return 0
        self.mutate_result = fail
        result = self.collect(6, "windows")
        self.assertTrue(result["rows"][0]["read"]["timeout"])
        self.assertEqual(result["error"], "timeout")

        def drift(command, index, data):
            if command == "query":
                entry = data["queries"][fixtures.NAME]
                entry["reference"]["result"][0]["value"][1] = "12"
                entry["first_result"]["sha256"] = external.bench.result_digest(entry["reference"])
            return 0
        self.mutate_result = drift
        self.collect(6, "windows")

    def test_live_late_or_misrouted_load_stops_at_first_bad_window(self):
        for change in (lambda data: data.update(max_pacing_lag_ms=501),
                       lambda data: data["route_acks"].pop(URLS[5] + "/r/large/api/v1/write")):
            def mutate(command, index, data):
                if command == "replay" and index == 2:
                    change(data)
                return 0
            self.mutate_result = mutate
            report = self.collect(6, "windows")
            self.assertEqual(len(report["rows"]), 2)
            self.assertEqual(report["rows"][-1]["write"]["acked_samples"], SERIES)
            self.assertFalse(self.exported)

    def test_export_requires_exact_points_and_postflight_same_tenant(self):
        self.points[0]["timestamps"][1] = START
        self.collect(6, "export")
        self.points = export()
        self.points[0]["values"].pop()
        self.points[0]["timestamps"].pop()
        self.collect(3, "export")
        self.points = export()

        def drift(state):
            if state["routes"]:
                state["routes"][0]["scope_id"] += 1
        self.mutate_state = drift
        self.collect(6, "postflight")

    def test_compare_rechecks_failures_topology_windows_bounds_and_query_cost(self):
        three, six = self.collect(3), self.collect(6)
        for change in (lambda s: s.pop("postflight"), lambda s: s["preflight"]["layout"].pop(),
                       lambda s: s.update(verified_points=1), lambda s: s["rows"].pop(),
                       lambda s: s["rows"].__setitem__(2, s["rows"][1]),
                       lambda s: s["plan"].update(loadgen_sha256="0" * 64),
                       lambda s: s["plan"].update(profile_sha256="b" * 64),
                       lambda s: s["plan"].update(max_errors=1), lambda s: s["plan"].update(waves=3),
                       lambda s: s["plan"].update(duration_s=5), lambda s: s["plan"].update(max_lag_ms=501),
                       lambda s: s["plan"].update(qps=1), lambda s: s["plan"].update(read_p99_ms=11),
                       lambda s: s["plan"].update(write_p99_ms=19), lambda s: s["plan"].update(levels=[1, 9, 18]),
                       lambda s: s["rows"][2]["write"]["nodes"].pop("3"),
                       lambda s: s["rows"][2]["write"].update(acked_samples=129),
                       lambda s: s["rows"][2]["write"].update(acked_samples_per_s=1000),
                       lambda s: s["rows"][2]["write"].update(retries=1),
                       lambda s: s["rows"][2]["write"].update(elapsed_ns=4_500_000_001),
                       lambda s: s["rows"][2]["read"].update(launch_lag_ns=500_000_001),
                       lambda s: s["rows"][2]["write"].update(max_pacing_lag_ms=501),
                       lambda s: s["rows"][-1]["write"].update(finished_at_unix_ms=START + 100000),
                       lambda s: s["rows"][2]["read"].update(max_schedule_lag_ms=501),
                       lambda s: s["rows"][2]["read"].update(started_unix_ms=START),
                       lambda s: s["rows"][2]["read"].update(errors=1),
                       lambda s: s["rows"][2]["read"].update(results_checked=7),
                       lambda s: s["rows"][2]["read"].update(query_sha256="2" * 64),
                       lambda s: s["rows"][2]["read"].update(result_sha256="1" * 64),
                       lambda s: s["rows"][2].update(within_latency=True)):
            with self.subTest(line=change.__code__.co_firstlineno):
                broken = deepcopy(three)
                change(broken)
                self.compare(broken, six, None)

    def test_no_measured_three_host_baseline_or_wrong_input_order(self):
        three, six = self.collect(3), self.collect(6)
        self.compare(six, three, None)
        for row in three["rows"][:2]:
            row["write"]["latency_ms"]["p99"] = 21
            row["within_latency"] = False
        result = self.compare(three, six, "insufficient")
        self.assertIsNone(result["ratio_lower"])

    def test_duplicate_json_and_existing_output_fail_closed(self):
        source = self.root / "raw.json"
        source.write_text('{"nodes": 3, "nodes": 6}')
        argv = ["compare", "--three", str(source), "--six", str(source)]
        result = self.invoke(argv, failure=True)
        self.assertEqual(result["error"], "ValueError")
        with self.assertRaises(SystemExit):
            scale.main([*argv, "--out", str(source)])
        self.assertEqual(source.read_text(), '{"nodes": 3, "nodes": 6}')
        self.assertFalse(self.calls)

    def test_no_ceiling_mixed_or_recovered_level_is_insufficient(self):
        three, six = self.collect(3), self.collect(6)
        for row in reversed(three["rows"][2:]):
            row["write"]["latency_ms"]["p99"] = 20
            row["within_latency"] = True
            result = self.compare(three, six, "insufficient")
            self.assertIsNone(result["ratio_lower"])
        for row in six["rows"][2:]:
            row["read"]["latency_ms"]["p99"] = 11
            row["within_latency"] = False
        result = self.compare(three, six, "upper_bound_below_minimum")
        self.assertEqual(result["ratio_upper"], 10 / 17)
