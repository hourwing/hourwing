#!/usr/bin/env python3
"""Offline positive and negative G2 controls, including the review's warmup case."""

import contextlib
from copy import deepcopy
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

BENCH = Path(__file__).resolve().parent
sys.dont_write_bytecode = True
sys.path.insert(0, str(BENCH))
import benchutil
import g2_acceptance as g2
import medians

INGEST = "s250k-r80"
RSS = "s1000000-r120"
PAYLOAD = b"offline fixture payload"
DIGEST = hashlib.sha256(PAYLOAD).hexdigest()
START = 1_700_000_000_000 // 86_400_000 * 86_400_000 + 3_600_000
G2_ENV = {"HOURWING_BENCH_REQUIRE_SPLIT": "1"}


def fixture_manifest(series=250_000, rounds=80):
    targets = series // 50_000
    offset = 15_000 // targets
    return {
        "format": "hourwing-loadgen/1", "workload": "avalanche-v0.7.0-scraped",
        "active_series": series, "unique_series": series, "rounds": rounds,
        "targets": targets, "gauges": 400, "counters": 100, "series_per_metric": 100,
        "label_count": 10, "labels_per_series": 15, "scrape_interval_ms": 15_000,
        "target_offset_step_ms": offset, "start_ms": START,
        "end_ms": START + (rounds - 1) * 15_000 + (targets - 1) * offset,
        "churn": None, "seed": 1, "batch": 2000, "crosses_utc_day": False,
        "total_samples": series * rounds, "requests_per_round": series // 2000,
        "requests": series // 2000 * rounds, "payloads_sha256": DIGEST, "payload_file_bytes": len(PAYLOAD),
    }


def fixture_loadgen():
    return {
        "mode": "split",
        "database": {"ip": "10.20.30.11", "boot_id": "db", "machine": "db"},
        "client": {"ip": "10.20.30.12", "boot_id": "client", "machine": "client"},
        "dataset_sha256": {"payloads.bin": DIGEST, "index.bin": "b" * 64, "manifest.json": "c" * 64},
        "binary_sha256": "d" * 64,
    }


def fixture_replay(manifest, rate=10_000):
    return dict(kind="replay", complete=True, acked_samples=manifest["total_samples"],
                samples_planned=manifest["total_samples"], first_request=0,
                requests_ok=manifest["requests"], requests_planned=manifest["requests"],
                requests_err=0, requests_failed_after_retries=0, requests_dropped_4xx=0,
                manifest_sha256=manifest["payloads_sha256"], acked_samples_per_s=rate,
                wall_seconds=manifest["total_samples"] / rate, concurrency=8, client_threads=4,
                order="shards", preload={"done": True, "sha256_ok": True},
                command=["hourwing-loadgen", "replay", "--preload", "auto", "--progress-interval", "1"])


def fixture_ingest():
    manifest = fixture_manifest()
    provenance = fixture_loadgen()
    options = dict(concurrency=8, client_threads=4, order="shards", preload="auto", progress_interval_s=1)
    sink = dict(fixture_replay(manifest, 20_000), g2=True, dataset_manifest=manifest, loadgen=provenance,
                replay_settings=options, sink_command=["hourwing-loadgen", "sink"])
    return dict(kind="ingest", system="hourwing", dataset=INGEST, dataset_manifest=manifest, g2=True,
                loadgen=provenance, replay=fixture_replay(manifest), concurrency=8, sink_evidence=sink,
                replay_settings=options, first_stop={"forced_kill": 0, "exit_code": 0},
                verify={"series_count": manifest["unique_series"], "export_ok": True},
                summary={"verify_ok": True, "replay_complete": True, "vm_all_rows_added": True,
                         "acked_samples_per_s": 10_000, "database_samples_per_s": 10_000,
                         "sink_samples_per_s": 20_000, "headroom_samples_per_s": 10_000,
                         "sink_over_database": 2, "bytes_per_sample_after_restart": 17})


def fixture_rss():
    manifest = fixture_manifest(1_000_000, 120)
    rate = 1_000_000 / 15
    offset = 1234
    # 600 seconds of SSH/preload before native timing and artifact collection after it.
    replay = dict(fixture_replay(manifest, round(rate)), rate_target_samples_per_s=rate,
                  duration_limit_s=1800, max_pacing_lag_ms=2, wall_seconds=1800,
                  started_at_unix_ms=START + 600_000 + offset,
                  finished_at_unix_ms=START + 2_400_010 + offset,
                  split_timing={"database": [[START, 0], [START + 2_400_200, 2_400_200]],
                                "client": [[START + 100 + offset, 10],
                                           [START + 2_400_050 + offset, 2_399_960]]})
    return dict(kind="rss-steady", system="hourwing", dataset=RSS, dataset_manifest=manifest, g2=True,
                loadgen=fixture_loadgen(), replay=replay, active_series=1_000_000,
                series_count=1_000_000, concurrency=32,
                duration_s=1800, sample_interval_s=5, rate_samples_per_s=rate)


class AcceptanceTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)

    def attach_window(self, record):
        csv = self.root / "rss.csv"
        # The old phase-based filter includes the full warmup and the post-workload copy.
        csv.write_text("unix_ms,phase,rss_kib,phys_footprint_bytes\n" + "".join(
            f"{START + t * 1000},paced,{100 + t},\n" for t in range(0, 2401, 5)
        ))
        window = g2.rss_window(record, csv)
        record["rss_window"] = window
        record["summary"] = dict(
            window, rss_bytes_per_active_series=round(window["rss_median_last_half_kib"] * 1024 / 1_000_000, 1)
        )
        return csv, window

    def test_manifest_checks_requested_name_shape_seed_and_schedule(self):
        ok = fixture_manifest()
        g2.check_manifest(INGEST, ok, "ingest")
        g2.check_manifest(INGEST, dict(ok, format="cdb-loadgen/1"), "ingest")
        with self.assertRaisesRegex(ValueError, "manifest format"):
            g2.check_manifest(INGEST, dict(ok, format="hourwing-loadgen/2"), "ingest")
        g2.check_manifest(RSS, fixture_manifest(1_000_000, 120), "rss-steady")
        with self.assertRaisesRegex(ValueError, "active_series"):
            g2.check_manifest("s1m-r40", ok, "ingest")
        for field, value in (("rounds", 79), ("gauges", 500), ("seed", 2), ("batch", 1000),
                             ("churn", {"every_rounds": 4}), ("end_ms", START)):
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, field):
                g2.check_manifest(INGEST, dict(ok, **{field: value}), "ingest")

    def test_disk_requires_a_graceful_first_stop(self):
        good = fixture_ingest()
        self.assertEqual(medians.run_valid(good), [])
        for forced, code in ((1, 137), (1, 0), (0, 7), (0, 143)):
            bad = dict(good, first_stop={"forced_kill": forced, "exit_code": code})
            self.assertIn("first_stop was not graceful", medians.run_valid(bad)[0])
        old = dict(good, g2=False, loadgen={"mode": "local"}, first_stop={"forced_kill": 1})
        self.assertEqual(medians.run_valid(old), [])

    def test_sink_must_match_and_strictly_exceed_the_database(self):
        good = fixture_ingest()
        self.assertEqual(g2.ingest_headroom(good)["sink_over_database"], 2)
        defects = (
            ("missing successful G2 sink", lambda r: r.pop("sink_evidence")),
            ("host pair", lambda r: r["sink_evidence"].update(loadgen={"mode": "split"})),
            ("host pair", lambda r: r["sink_evidence"]["loadgen"].update(binary_sha256="e" * 64)),
            ("host pair", lambda r: r["sink_evidence"]["loadgen"]["dataset_sha256"].update({"index.bin": "e" * 64})),
            ("replay settings", lambda r: r["sink_evidence"].update(replay_settings={"concurrency": 32})),
            ("sink data manifest differs", lambda r: r["sink_evidence"].update(
                dataset_manifest=dict(r["dataset_manifest"], format="cdb-loadgen/1"))),
            ("planned client parameters", lambda r: r["sink_evidence"].update(order="series")),
            ("actual preload modes", lambda r: r["sink_evidence"].update(preload={"done": False})),
            ("had errors", lambda r: r["sink_evidence"].update(requests_err=1)),
            ("full planned workload", lambda r: r["sink_evidence"].update(acked_samples=1)),
            ("must exceed", lambda r: r["sink_evidence"].update(acked_samples_per_s=10_000)),
            ("must exceed", lambda r: r["sink_evidence"].update(acked_samples_per_s=9000)),
        )
        for message, mutate in defects:
            with self.subTest(message=message, mutate=mutate):
                r = deepcopy(good)
                r["sink_evidence"] = deepcopy(r["sink_evidence"])
                mutate(r)
                self.assertIn(message, medians.run_valid(r)[0])

    def test_rss_alignment_matches_review_and_rejects_slow_or_short_windows(self):
        record = fixture_rss()
        csv, window = self.attach_window(record)
        old = subprocess.check_output([sys.executable, "-B", "-I", str(BENCH / "benchutil.py"),
                                       "rss-stats", str(csv)], text=True)
        self.assertEqual(json.loads(old)["phases"]["paced"]["last_half"]["rss_kib_median"], 1900)
        self.assertEqual(window["rss_median_last_half_kib"], 2050)
        self.assertEqual(medians.run_valid(record), [])
        for change, diagnosis in (
            ({"acked_samples": 30_000_000, "acked_samples_per_s": 16_667}, "full planned workload"),
            ({"acked_samples_per_s": 16_667}, "achieved rate"),
            ({"wall_seconds": 900}, "actual send window"),
            ({"duration_limit_s": 900}, "paced for the full"),
            ({"max_pacing_lag_ms": 40_000}, "pacing lag"),
        ):
            with self.subTest(change=change):
                deficient = deepcopy(record)
                deficient["replay"].update(change)
                self.assertIn(diagnosis, medians.run_valid(deficient)[0])

    def test_rss_rejects_a_sampling_gap_and_uncertain_clock(self):
        record = fixture_rss()
        csv, _ = self.attach_window(record)
        lines = csv.read_text().splitlines()
        csv.write_text("\n".join([lines[0], *[row for row in lines[1:]
                         if not START + 1_650_000 <= int(row.split(",")[0]) <= START + 1_675_000]]) + "\n")
        sparse = g2.rss_window(record, csv)
        with self.assertRaisesRegex(ValueError, "coverage too sparse"):
            g2.check_rss_coverage(sparse, 5000)
        record["replay"]["split_timing"]["database"][1][0] += 15_000
        record["replay"]["split_timing"]["database"][1][1] += 15_000
        with self.assertRaisesRegex(ValueError, "clock offset uncertainty"):
            g2.rss_window(record, csv)

    def test_series_count_response_preserves_integer_precision(self):
        path = self.root / "count.json"
        for data, expected in (([250_000], "250000"), (["00000"], "0"), (["250000"], "250000"),
                               ([250_000.5], ""), ([True], ""), ([-1], ""), ([1, 2], ""), ("250000", "")):
            with self.subTest(data=data):
                path.write_text(json.dumps({"data": data}))
                with contextlib.redirect_stdout(io.StringIO()) as output:
                    benchutil.cmd_series_count(path)
                self.assertEqual(output.getvalue().strip(), expected)

    def test_reopened_ingest_requires_measured_count_and_export(self):
        record = fixture_ingest()
        planned = record["dataset_manifest"]["unique_series"]
        for system in ("vm", "hourwing"):
            record["system"] = system
            self.assertEqual(medians.run_valid(record, formal=True), [])
            for count in (None, planned - 1, planned + 1, float(planned), True):
                with self.subTest(system=system, count=count):
                    bad = dict(record, verify={"series_count": count, "export_ok": True})
                    self.assertIn("reopened database series_count", medians.run_valid(bad, formal=True)[0])
            bad = dict(record, verify={"series_count": planned, "export_ok": False})
            self.assertIn("sample export", medians.run_valid(bad, formal=True)[0])

        local = dict(record, g2=False, loadgen={"mode": "local"}, verify={"export_ok": True})
        self.assertEqual(medians.run_valid(local), [])

    def test_formal_rss_requires_database_count_to_match_manifest(self):
        good = fixture_rss()
        self.attach_window(good)
        for system in ("hourwing", "vm"):
            good["system"] = system
            self.assertEqual(medians.run_valid(good, formal=True), [])
            cases = (
                ("missing", {}, "series_count is missing"),
                ("null", {"series_count": None}, "series_count is missing"),
                ("float", {"series_count": 1_000_000.0}, "is not an integer"),
                ("short", {"series_count": 999_999}, "999999 differs from the manifest"),
                ("extra", {"series_count": 1_000_001}, "1000001 differs from the manifest"),
            )
            for label, fields, diagnosis in cases:
                with self.subTest(system=system, count=label):
                    bad = dict(good)
                    del bad["series_count"]
                    bad.update(fields)
                    with self.assertRaisesRegex(ValueError, diagnosis):
                        g2.validate_rss(bad)
                    self.assertIn(diagnosis, medians.run_valid(bad, formal=True)[0])

        local = dict(good, g2=False, loadgen={"mode": "local"})
        del local["series_count"]
        self.assertEqual(medians.run_valid(local), [])

    def test_formal_medians_reject_review_defects_and_keep_failed_comparison_status(self):
        good_ingest, good_rss = fixture_ingest(), fixture_rss()
        self.attach_window(good_rss)
        controls = [
            ("good-ingest", good_ingest, None, 0),
            ("good-rss", good_rss, None, 0),
            ("mislabelled", good_ingest, lambda r: r.update(dataset_manifest=fixture_manifest(1_000_000, 40)), 1),
            ("forced-stop", good_ingest, lambda r: r.update(first_stop={"forced_kill": 1, "exit_code": 137}), 1),
            ("no-margin", good_ingest, lambda r: r["sink_evidence"].update(acked_samples_per_s=10_000), 1),
            ("slow-rss", good_rss, lambda r: r["replay"].update(acked_samples_per_s=16_667), 1),
            ("short-db-count", good_rss, lambda r: r.update(series_count=999_999), 1),
            ("no-reopened-count", good_ingest, lambda r: r["verify"].pop("series_count"), 1),
        ]
        for label, good, defect, expected in controls:
            with self.subTest(case=label):
                results = self.root / label
                results.mkdir()
                kind = "rss" if good["kind"] == "rss-steady" else "ingest"
                argv = ["medians.py", kind, "--datasets", good["dataset"], "--results-dir", str(results)]
                if kind == "ingest":
                    argv.extend(("--concurrency", "8"))

                def driver(cmd, _env):
                    _, system, dataset, *rest = cmd
                    rid = rest[-1]
                    r = deepcopy(good)
                    r.update(system=system, run_id=rid)
                    if defect and (system, rid) == ("hourwing", "2"):
                        defect(r)
                    suffix = f"c8-run{rid}" if kind == "ingest" else f"rss-run{rid}"
                    (results / f"{system}-{dataset}-{suffix}.json").write_text(json.dumps(r))
                    return 0

                with patch.dict(os.environ, G2_ENV), patch.object(sys, "argv", argv), patch.object(medians, "run", driver):
                    with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                        self.assertEqual(medians.main(), expected)
                path, = results.glob("medians-*.json")
                report = json.loads(path.read_text())
                self.assertEqual(report["comparison_complete"], expected == 0)
                self.assertEqual([r["valid_runs"] for r in report["groups"]], [3 - expected, 3])
                self.assertTrue(all(bool(r["medians"]) == (expected == 0) for r in report["groups"]))


if __name__ == "__main__":
    unittest.main()
