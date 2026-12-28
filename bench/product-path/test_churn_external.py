"""Offline tests. No service, real load generator or network is required."""
from contextlib import redirect_stdout
from copy import deepcopy
import io
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

import churn_external as ce

START = 1_700_000_000_000
BUILD = "v1.158.0-cluster"
# Documentation addresses only.
INSERT = "http://192.0.2.10:8480"
SELECT = "http://192.0.2.11:8481"
STORAGE = [f"http://192.0.2.{i}:8482" for i in (1, 2, 3)]


def destination(vm=False):
    if vm:
        return ce.target("vm", "reference", BUILD, "17:2", INSERT, SELECT)
    return ce.target("hourwing", "candidate", "revision", "large:v5", INSERT, SELECT)


def manifest(offset=0):
    m = ce.expected_manifest(ce.plan(START), offset)
    m.update(generator={"crate": "hourwing-loadgen"}, payload_file_bytes=10_000,
             payloads_sha256=f"{offset:064x}", counter_state=dict(
                 format="hourwing-counter-state/1", sha256="b" * 64, through_round=offset + 19,
                 seed=1, origin_ms=START, batch=2000, file_bytes=16_000_000, scrape_interval_ms=15000))
    return m


def receipt(dest, m):
    n = m["requests"]
    dataset = {k: m[k] for k in ("active_series", "unique_series", "rounds", "requests", "total_samples",
                                  "start_ms", "end_ms", "batch", "payload_file_bytes")}
    return dict(kind="replay", url=dest["write_url"], order="series", concurrency=32, client_threads=4,
                rate_target_samples_per_s=ce.RATE, duration_limit_s=None, first_errors=[],
                manifest_sha256=m["payloads_sha256"], dataset=dataset, first_request=0,
                requests_planned=n, requests_ok=n, requests_err=0, retries=0, requests_dropped_4xx=0,
                requests_failed_after_retries=0, stopped_by_duration=False, complete=True,
                acked_samples=m["total_samples"], samples_planned=m["total_samples"],
                status_counts={"204": n}, latency_ms={"count": n, "p99": 10.0}, wall_seconds=299.0,
                max_pacing_lag_ms=0.2, started_at_unix_ms=START, finished_at_unix_ms=START + 299_000)


def probes(dest, m):
    checks = []
    for i in range(32):
        t, metric, sid = (199, 499, 99) if i == 1 else (0, 0, i)
        cycle = m["round_offset"] // 240 if sid < 10 else 0
        name = ce.bench.metric_name(metric, 400)
        sel = (f'{{__name__="{name}",cycle_id="{cycle}",instance="avalanche-{t}:9001",'
               f'job="avalanche",series_id="{sid}"}}')
        first = m["start_ms"] + t * 75
        checks.append(dict(selector=sel, ok=True, problem=None, expected_samples=20, got_samples=20,
                           first_ts=first, last_ts=first + 19 * 15000))
    return dict(kind="verify", url=dest["read_base"], seed=1 ^ m["round_offset"], series_checked=32, series_ok=32,
                ok=True, checks=checks)


def distribution(offset, at):
    return {"resultType": "vector", "result": [
        dict(metric=dict(series_id=str(i), cycle_id=str(offset // 240 if i < 10 else 0), samples="20"),
             value=[at / 1000, "200"]) for i in range(100)]}


class FakeClock:
    now = 0

    def monotonic(self):
        return self.now

    def time_ns(self):
        return int((START + self.now * 1000) * 1_000_000)

    def sleep(self, seconds):
        self.now += seconds


class PlanTests(unittest.TestCase):
    def test_fixed_24_hours_without_payload_generation(self):
        with tempfile.TemporaryDirectory() as folder, patch.object(ce, "invoke") as proc, \
                patch.object(ce, "fetch") as fetch, redirect_stdout(io.StringIO()):
            path = Path(folder) / "plan.json"
            ce.main(["plan", "--out", str(path), "--start-ms", str(START)])
            proc.assert_not_called()
            fetch.assert_not_called()
            p = ce.read(path)
            self.assertEqual(p["active_series"], 10_000_000)
            self.assertEqual(p["new_series_per_transition"], 1_000_000)
            self.assertEqual(p["rounds"], 5760)
            self.assertEqual(p["total_samples"], 57_600_000_000)
            self.assertEqual(p["unique_series"], 33_000_000)
            self.assertEqual(p["duration_s"], 86400)
            self.assertEqual(p["rounds"] // p["window_rounds"], 288)
            self.assertEqual(p["churn_every"] * p["step_ms"], 3_600_000)
            ce.check_plan(p)
            for field, changed in (("churn", 0.01), ("rounds", 240), ("seed", True),
                                   ("start_ms", START + 10), ("order", "none"), ("window_rounds", 5760)):
                with self.subTest(field=field), self.assertRaises(ValueError):
                    ce.check_plan({**p, field: changed})
            with self.assertRaises(FileExistsError):
                ce.save(path, p)
            with self.assertRaises(ValueError):
                ce.decode('{"start_ms":1,"start_ms":2}')

    def test_no_reset_or_gap_at_hour_or_final_window(self):
        p = ce.plan(START)
        previous = None
        for offset in range(0, 5760, 20):
            m = manifest(offset)
            ce.check_manifest(p, offset, m)
            if previous:
                self.assertEqual(previous["end_ms"] + 75, m["start_ms"])
            previous = m
        self.assertEqual(previous["end_ms"], START + 86_400_000 - 75)
        for k, value in (("round_offset", 0), ("start_ms", START), ("churn", None), ("rounds", 19)):
            with self.assertRaises(RuntimeError):
                ce.check_manifest(p, 240, {**manifest(240), k: value})
        with self.assertRaises(RuntimeError):
            ce.check_manifest(p, 240, {**manifest(240), "counter_state": manifest(220)["counter_state"]})

    def test_gen_keeps_absolute_origin_and_chains_only_immediate_window(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(ce, "invoke", return_value=1) as invoke:
            root = Path(tmp)
            for offset in (0, 240):
                with self.assertRaisesRegex(ValueError, "gen exit"):
                    ce.generate("loadgen", ce.plan(START), offset, root / str(offset), root / "cache",
                                root / "previous" if offset else None)
                args = invoke.call_args.args[3]
                self.assertEqual(args[args.index("--start-ms") + 1], START)
                self.assertEqual(args[args.index("--round-offset") + 1], offset)
                self.assertEqual(args[args.index("--rounds") + 1], 20)
                self.assertEqual(args[args.index("--churn-every") + 1], 240)
                self.assertEqual(args[args.index("--churn") + 1], 0.1)
                self.assertIn("--counter-state", args)
                self.assertNotIn("--force", args)
                self.assertEqual("--previous-window" in args, bool(offset))
                if offset:
                    self.assertEqual(args[args.index("--previous-window") + 1], root / "previous")

    def test_explicit_routing_and_no_alternate_target(self):
        hw, vm = destination(), destination(True)
        self.assertEqual(hw["write_url"], INSERT + "/r/large:v5/api/v1/write")
        self.assertEqual(hw["read_base"], SELECT + "/r/large:v5")
        self.assertEqual(vm["write_url"], INSERT + "/insert/17:2/prometheus/api/v1/write")
        self.assertEqual(vm["read_base"], SELECT + "/select/17:2/prometheus")
        self.assertNotEqual(hw["ack_contract"], vm["ack_contract"])
        for bad in ("platform", "Default:sub", "", "a:b:c", "a..b", "/other", "a?b", "x%23", "a."):
            with self.assertRaises(ValueError):
                ce.target("hourwing", "cluster", "rev", bad, INSERT, SELECT)
        for bad in ("", "multitenant", "01", "0:1:2", "4294967296", "1/2"):
            with self.assertRaises(ValueError):
                ce.target("vm", "cluster", BUILD, bad, INSERT, SELECT)
        for bad in ("", "http://localhost:80", INSERT + "/r/b", INSERT + "?x", INSERT + "#",
                    INSERT.replace("http://", "http://user:pass@"), INSERT.replace("http:", "https:")):
            with self.assertRaises(ValueError):
                ce.origin(bad)
        with self.assertRaises(ValueError):
            ce.target("vm", "cluster", BUILD, "0", INSERT, SELECT, [INSERT] * 3)


class EvidenceTests(unittest.TestCase):
    def test_real_ack_contract_and_rate_bound_to_destination(self):
        p, m = ce.plan(START), manifest()
        hw, vm = destination(), destination(True)
        r = receipt(hw, m)
        ce.check_replay(p, hw, m, r)
        ce.check_replay(p, vm, m, dict(receipt(vm, m), status_counts={"200": m["requests"]}))
        for bad in (dict(status_counts={"200": m["requests"]}), dict(url=vm["write_url"]),
                    dict(retries=1), dict(acked_samples=m["total_samples"] - 1), dict(complete=False),
                    dict(first_request=1), dict(rate_target_samples_per_s=1.0),
                    dict(alternate_url=vm["write_url"]), dict(manifest_sha256="e" * 64)):
            with self.assertRaises((RuntimeError, ValueError)):
                ce.check_replay(p, hw, m, {**r, **bad})

    def test_nonzero_replay_preserves_rejections_unconfirmed_and_timeout_lower_bound(self):
        dest, m = destination(), manifest()
        r = receipt(dest, m)
        r.update(complete=False, acked_samples=m["total_samples"] - 8000, requests_err=4,
                 status_counts={"transport_error": 2, "429": 1, "503": 1, "204": m["requests"] - 4},
                 first_errors=["t=0.001s request=5: timeout after 30s",
                               "t=0.002s request=1: HTTP 503: timeout after 30s"])
        report = {}
        with tempfile.TemporaryDirectory() as tmp, patch.object(ce, "invoke", return_value=1) as invoke:
            root = Path(tmp)
            ce.save(root / "replay.json", r)
            with self.assertRaisesRegex(ValueError, "replay exit 1"):
                ce.replay("loadgen", ce.plan(START), dest, root, root, m, report)
            args = invoke.call_args.args[3]
            self.assertEqual(args[args.index("--max-retries") + 1], 0)
            self.assertEqual(args[args.index("--url") + 1], dest["write_url"])
            self.assertEqual(ce.read(root / "replay.json"), r)
        errors = report["last_write"]
        self.assertEqual(errors["unacknowledged_samples"], 8000)
        self.assertEqual(errors["status_counts"]["429"], 1)
        self.assertEqual(errors["http_errors"], {"429": 1, "503": 1})
        self.assertEqual(errors["observed_timeouts"], 1)
        self.assertEqual(errors["other_or_unclassified_transport"], 1)

    def test_complete_ack_does_not_hide_missing_readback_or_stale_cycle(self):
        dest, m = destination(True), manifest(240)
        receipt = probes(dest, m)
        ce.check_probes(dest, m, receipt)
        bad = deepcopy(receipt)
        bad["checks"][0].update(ok=False, got_samples=0, problem="expected exactly 1 series, got 0")
        with self.assertRaises(ce.MissingSamples):
            ce.check_probes(dest, m, bad)
        with self.assertRaises(RuntimeError):
            ce.check_probes(dest, m, dict(receipt, seed=1))
        with self.assertRaisesRegex(ValueError, "generation"):
            ce.check_probes(dest, m, dict(probes(dest, manifest(0)), seed=receipt["seed"]))
        bad = deepcopy(receipt)
        bad["checks"][1]["last_ts"] += 1
        with self.assertRaisesRegex(ValueError, "interval"):
            ce.check_probes(dest, m, bad)
        with self.assertRaises(RuntimeError):
            ce.check_probes(destination(), m, receipt)

    def test_all_metric_count_bins_and_boundary_times(self):
        m = manifest(240)
        url, at = ce.count_url(destination(True), m, 499)
        params = parse_qs(urlsplit(url).query)
        self.assertIn("avalanche_counter_metric_mmmmm_0_99_total[300s]", params["query"][0])
        self.assertEqual(params["deny_partial_response"], ["1"])
        self.assertLess(m["end_ms"], at)
        self.assertLess(at, manifest(260)["start_ms"])
        self.assertLess(manifest(220)["end_ms"], at - 300_000)
        ce.check_distribution(distribution(240, at), 240, at)
        for key, value in (("samples", "19"), ("samples", "21"), ("cycle_id", "0"), ("series_id", "1")):
            bad = distribution(240, at)
            bad["result"][0]["metric"][key] = value
            with self.assertRaises(ValueError):
                ce.check_distribution(bad, 240, at)
        bad = distribution(240, at)
        bad["result"].pop()
        with self.assertRaises(ce.MissingSamples):
            ce.check_distribution(bad, 240, at)
        with self.assertRaises(ValueError):
            ce.response([url, 200, '{"status":"success","isPartial":true,"data":[]}'], url)

    def test_missing_rss_or_disk_never_uses_generator_or_payload_size(self):
        samples = [dict(origin=url, status=200, lines=["process_resident_memory_bytes 1000"])
                   for url in STORAGE]
        self.assertEqual(ce.rss_total(samples, STORAGE), 3000)
        samples[0]["lines"] = []
        with self.assertRaises(ValueError):
            ce.rss_total(samples, STORAGE)
        report = dict(storage_dirs=["a", "b", "c"], started_unix_ms=START)
        disk = [dict(root=r, files=1, allocated_bytes=19_200_000_000, unix_ms=START + 86_400_000)
                for r in report["storage_dirs"]]
        full = ce.resources(report, [10_000_000] * 288, disk)
        self.assertEqual(full["missing"], [])
        self.assertEqual(full["peak_sampled_rss_bytes_per_active_series"], 1.0)
        self.assertEqual(full["end_of_writes_allocated_bytes_per_logical_sample"], 1.0)
        missing = ce.resources(report, [10_000_000] * 287, disk[:-1])
        self.assertEqual(set(missing), {"missing"})
        self.assertEqual(len(missing["missing"]), 2)


class PipelineTests(unittest.TestCase):
    def test_one_lookahead_and_absolute_periods_across_hour(self):
        clock = FakeClock()
        offsets = []

        def generate(binary, plan, offset, folder, dataset, previous):
            folder.mkdir()
            dataset.mkdir()
            self.assertLessEqual(len(list(dataset.parent.iterdir())), 2)
            if offset:
                self.assertEqual(previous.name, str(offset - 20))
                self.assertTrue(previous.is_dir())
            return manifest(offset)

        def replay(binary, plan, dest, folder, dataset, m, report):
            offsets.append(m["round_offset"])
            self.assertEqual(clock.now, m["round_offset"] * 15)
            clock.sleep(299.25)
            return receipt(dest, m)

        with tempfile.TemporaryDirectory() as tmp, patch.object(ce, "generate", generate), \
                patch.object(ce, "replay", replay), patch.object(ce, "time", clock), \
                patch.object(ce, "ROUNDS", 260):
            report = dict(target=destination(), plan=ce.plan(START), acked_samples=0)
            ce.ingest(Path(tmp), "loadgen", report)
            self.assertEqual(report["write_elapsed_s"], 3900)
            self.assertEqual(report["acked_samples"], 2_600_000_000)
            self.assertEqual(offsets, list(range(0, 260, 20)))
            self.assertEqual(len(list(Path(tmp).iterdir())), 13)

    def test_a_bounded_client_cannot_claim_a_fast_or_missed_period(self):
        r = receipt(destination(), manifest())
        t = dict(round_offset=0, launch_s=0.0, return_s=299.1)
        ce.check_timing(t, r, 0, 0)
        ce.check_timing(t, dict(r, wall_seconds=298.95), 0, 0)
        for timing, replay in ((dict(t, launch_s=16), r), (t, dict(r, wall_seconds=1)),
                               (t, dict(r, max_pacing_lag_ms=15001)), (dict(t, return_s=321), r)):
            with self.assertRaises(ValueError):
                ce.check_timing(timing, replay, 0, 0)

    def run_fixture(self, root, vm):
        dest = destination(vm)
        clock = FakeClock()
        m = manifest()

        def generate(binary, plan, offset, folder, dataset, previous):
            folder.mkdir()
            ce.save(folder / "manifest.json", m)
            return m

        def invoke(binary, folder, cmd, args, timeout):
            result = args[args.index("--result") + 1]
            if cmd == "replay":
                self.assertEqual(args[args.index("--url") + 1], dest["write_url"])
                ce.save(result, receipt(dest, m))
                clock.sleep(299.1)
            else:
                self.assertEqual(cmd, "verify")
                self.assertEqual(args[args.index("--url") + 1], dest["read_base"])
                ce.save(result, probes(dest, m))
            return 0

        _, at = ce.count_url(dest, m, 0)
        data = ce.encode(dict(status="success", data=distribution(0, at)))

        def fetch(url):
            self.assertTrue(url.startswith(dest["read_base"] + "/api/v1/"))
            if urlsplit(url).path.endswith("/series"):
                return 200, '{"status":"success","data":[]}'
            return 200, data

        out = root / dest["backend"]
        with patch.object(ce, "generate", generate), patch.object(ce, "invoke", invoke), \
                patch.object(ce, "fetch", fetch), patch.object(ce, "time", clock), redirect_stdout(io.StringIO()):
            ce.main(["run", "--backend", dest["backend"], "--plan", str(root / "plan.json"),
                     "--loadgen", sys.executable, "--out", str(out), "--cluster", dest["cluster"],
                     "--build", dest["build"], "--write-origin", INSERT, "--read-origin", SELECT,
                     "--tenant", dest["tenant"]])
        return out

    def test_offline_compare_rechecks_raw_readback_and_refuses_unmatched_input(self):
        # Shorten only the mocked loop. There is no short-run switch in the product CLI.
        with tempfile.TemporaryDirectory() as tmp, patch.object(ce, "ROUNDS", 20), \
                patch.object(ce, "fetch", side_effect=AssertionError("unexpected network")):
            root = Path(tmp)
            ce.save(root / "plan.json", ce.plan(START))
            left = self.run_fixture(root, False)
            right = self.run_fixture(root, True)
            hw, vm = ce.checked_run(left, "hourwing"), ce.checked_run(right, "vm")
            result = ce.compare(hw, vm)
            self.assertFalse(result["gate_evaluated"])
            self.assertEqual(result["hourwing_over_vm"], {"acked_samples_per_wall_s": 1.0})
            self.assertEqual(len(result["vm"]["missing"]), 2)
            for changed in (dict(plan_sha256="a" * 64), dict(loadgen_sha256="c" * 64),
                            dict(summary=dict(vm["summary"], payload_sequence_sha256="e" * 64))):
                with self.assertRaises(ValueError):
                    ce.compare(hw, {**vm, **changed})
            (ce.window_dir(right, 0) / "counts.jsonl.gz").unlink()
            with self.assertRaises(FileNotFoundError):
                ce.checked_run(right, "vm")
            (ce.window_dir(left, 0) / "replay.json").unlink()
            with self.assertRaises(FileNotFoundError):
                ce.checked_run(left, "hourwing")


if __name__ == "__main__":
    unittest.main()
