"""Offline unit tests for churn-bench.py (no server binary or network required)."""
from copy import deepcopy
from datetime import datetime, timezone
from contextlib import redirect_stdout
import io
import json
import struct
import tempfile
from unittest.mock import patch
import importlib.util
from pathlib import Path
import unittest

HERE = Path(__file__).resolve().parent
SPEC = importlib.util.spec_from_file_location("churn_bench", HERE / "churn-bench.py")
cb = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(cb)


def query_run(scale, engine="hourwing"):
    tip = 1797679500000
    starts = cb.b1_wave_starts("same-day", scale, tip)
    meta = dict(active_tip_ms=tip, active_start_ms=tip-39*15000, targets=1, gauges=1, counters=1,
                spm=2, active_series=4, seed=1, batch=2, warmup_rounds=20, steady_rounds=20,
                retired_rounds=4, scale=scale, mode="same-day", wave_starts=starts,
                active_tip_utc_date=cb.utc_date_str(tip), min_retired_utc_date=cb.utc_date_str(starts[0]))
    data = {"snapshots": {}}
    for kind, names in cb.QUERY_NAMES.items():
        count = 24 // len(names)
        queries = {}
        for name in names:
            end = tip // 1000 - (int(name[-1]) * 15 if "_m" in name else 0)
            matrix = name.startswith("Q3")
            row = {"metric": {"instance": "avalanche-0:9001"}}
            if matrix:
                row["values"] = [[t, "20"] for t in range(end-180, end+1, 30)]
            else:
                row["value"] = [end, "20"]
            snap = {"resultType": "matrix" if matrix else "vector", "result": [row]}
            data["snapshots"][name] = snap
            queries[name] = dict(requests=count, results_checked=count, statuses={"200": count},
                                 max_rel_diff=0.0, latency_ms={"p99": 2.0 if scale == 1 else 2.2}, errors=[],
                                 first_result=dict(sha256=cb.result_digest(snap), result_type=snap["resultType"], entries=1))
        data[kind] = dict(queries=queries, qps_target=12.0, duration_s=2.0, warmup_s=0.0,
                          check_results="exact" if engine == "hourwing" else "vm",
                          overall=dict(requests=24, results_checked=24, statuses={"200": 24}, errors=[]))
    def receipt(start, rounds):
        n = rounds * 2
        dataset = dict(active_series=4, unique_series=4, rounds=rounds, requests=n, total_samples=4*rounds,
                       start_ms=start, end_ms=start+(rounds-1)*15000, batch=2, payload_file_bytes=90)
        return dict(replay_fixture()[1], dataset=dataset, first_request=0, requests_planned=n, requests_ok=n,
                    samples_planned=4*rounds, acked_samples=4*rounds, status_counts={"204": n})

    def rss(total):
        return dict(sum_rss_bytes=total, nodes={str(i): dict(rss_bytes=n) for i,n in enumerate([100,100,total-200])})

    return dict(engine=engine, scale=scale, passed=True, meta=meta, benchmark="b1b2-same-day",
                cold_b2=True, b2_warm=data, b2_cold=deepcopy(data),
                active_replay=receipt(meta["active_start_ms"], 40), retired_replays=[receipt(ts,4) for ts in starts],
                binary_sha256="b"*64, loadgen_sha256="c"*64, active_phase_peak_rss_bytes=4800,
                settled_rss=rss(4000 if scale == 1 else 4200), empty_cluster_rss=rss(800 if scale == 1 else 680),
                rss_per_active_bytes=dict(steady=1000.0 if scale == 1 else 1050.0,
                                          net_steady=800.0 if scale == 1 else 880.0, peak=1200.0))


def replay_fixture():
    dataset = dict(active_series=5, unique_series=10, rounds=2, requests=6, total_samples=10,
                   start_ms=15000, end_ms=30000, batch=2, payload_file_bytes=90)
    manifest = dict(dataset, requests_per_round=3, payloads_sha256="a"*64)
    receipt = dict(dataset=dataset, manifest_sha256="a"*64, first_request=3, requests_planned=3,
                   requests_ok=3, requests_err=0, retries=0, requests_dropped_4xx=0,
                   requests_failed_after_retries=0, stopped_by_duration=False, complete=True,
                   samples_planned=5, acked_samples=5, status_counts={"204": 3})
    return manifest, receipt


class ChurnBenchTests(unittest.TestCase):
    def test_gen_start_ms_compensates_round_offset(self):
        desired = 1_797_500_000_000
        arg = cb.gen_start_ms_arg(desired, round_offset=12)
        self.assertEqual(arg + 12 * cb.SCRAPE_MS, desired)

    def test_b1_same_day_waves_stay_in_utc_day_and_past_active_window(self):
        tip = int(datetime(2026, 12, 17, 10, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
        w1 = cb.b1_wave_starts("same-day", 1, tip)
        w10 = cb.b1_wave_starts("same-day", 10, tip)
        self.assertEqual(len(w1), 1)
        self.assertEqual(len(w10), 10)
        self.assertEqual(w10, sorted(w10))
        self.assertEqual(w1[0], tip - 165 * 60_000)
        self.assertEqual(w10[0], tip - 300 * 60_000)
        self.assertEqual(w10[-1], tip - 165 * 60_000)
        for ts in w10:
            self.assertEqual(cb.utc_date_str(ts), "2026-12-17")
            self.assertGreaterEqual(tip - ts, 165 * 60_000)

    def test_b1_same_day_rejects_early_utc_hour(self):
        tip = int(datetime(2026, 12, 17, 3, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
        with self.assertRaises(ValueError):
            cb.b1_wave_starts("same-day", 10, tip)

    def test_b1_multi_day_waves_cross_ten_prior_utc_days(self):
        tip = int(datetime(2026, 12, 17, 1, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
        w10 = cb.b1_wave_starts("multi-day", 10, tip)
        dates = [cb.utc_date_str(ts) for ts in w10]
        self.assertEqual(len(set(dates)), 10)
        self.assertEqual(dates[0], "2026-12-07")
        self.assertEqual(dates[-1], "2026-12-16")

    def test_compare_pair_and_digest_mismatch(self):
        r1, r10 = query_run(1), query_run(10)
        cmp = cb.compare_pair(r1, r10)
        self.assertEqual(cmp["digest_mismatches"], [])
        self.assertAlmostEqual(cmp["rss_growth"]["steady"], 0.05)
        self.assertAlmostEqual(cmp["rss_growth"]["net_steady"], 0.10)
        self.assertAlmostEqual(cmp["queries"]["b2_warm"]["Q1"]["p99_growth"], 0.10)
        self.assertEqual(len(cmp["queries"]["b2_cold"]), 11)
        for phase in ("b2_warm", "b2_cold"):
            data = r10[phase]
            snap = data["snapshots"]["Q2_m1"]
            snap["result"][0]["value"][1] = "21"
            data["moving"]["queries"]["Q2_m1"]["first_result"]["sha256"] = cb.result_digest(snap)
        self.assertEqual(len(cb.compare_pair(r1, r10)["digest_mismatches"]), 2)

    def test_incomplete_or_inconsistent_measurements_fail_closed(self):
        for corrupt in (
            lambda r: r["b2_warm"]["fixed"]["queries"].pop("Q2"),
            lambda r: r["b2_cold"]["fixed"]["queries"]["Q3"]["first_result"].update(sha256=None),
            lambda r: r["b2_warm"]["moving"]["queries"]["Q2_m0"]["first_result"].update(sha256="b"*64),
            lambda r: r["b2_cold"]["moving"]["queries"]["Q3_m3"].update(statuses={"500": 3}),
            lambda r: r["b2_warm"]["fixed"]["queries"]["Q1"].update(errors=["bad JSON"]),
            lambda r: r["b2_warm"]["fixed"]["queries"]["Q1"].update(results_checked=1),
            lambda r: r["b2_warm"]["fixed"]["queries"].update(Q4={}),
            lambda r: r["b2_warm"]["fixed"].pop("check_results"),
            lambda r: r["b2_cold"]["moving"]["overall"].update(requests=0),
            lambda r: r["b2_cold"]["snapshots"]["Q3"]["result"][0]["values"].pop(),
            lambda r: r.pop("b2_cold"),
            lambda r: r.pop("b2_warm"),
            lambda r: r.update(passed=False),
            lambda r: r["meta"].update(seed=2),
            lambda r: r["active_replay"].update(manifest_sha256="d"*64),
            lambda r: r.update(engine="vm"),
            lambda r: r.update(scale=1),
            lambda r: r["settled_rss"].update(sum_rss_bytes=9999),
            lambda r: r["rss_per_active_bytes"].update(steady=40.0),
            lambda r: r["retired_replays"].pop(),
            lambda r: r["active_replay"].update(acked_samples=1),
        ):
            with self.subTest(line=corrupt.__code__.co_firstlineno):
                r10 = query_run(10)
                corrupt(r10)
                self.assertTrue(cb.compare_pair(query_run(1), r10)["digest_mismatches"])
        with self.assertRaisesRegex(RuntimeError, "duplicate"):
            cb._q_index({"fixed": {"queries": [{"name": n} for n in ("Q1", "Q2", "Q3", "Q1")]}})
        with self.assertRaisesRegex(ValueError, "duplicate"):
            json.loads('{"Q1": {}, "Q1": {}}', object_pairs_hook=cb.unique_keys)

    def test_vm_roundoff_and_bad_vm_exit(self):
        vm1, vm10 = query_run(1, "vm"), query_run(10, "vm")
        for phase in ("b2_warm", "b2_cold"):
            data = vm10[phase]
            snap = data["snapshots"]["Q3_m2"]
            snap["result"][0]["values"][1][1] = "20.000000000000004"
            data["moving"]["queries"]["Q3_m2"]["first_result"]["sha256"] = cb.result_digest(snap)
        comparison = cb.compare_pair(vm1, vm10)
        self.assertEqual(comparison["digest_mismatches"], [])
        self.assertEqual(len(comparison["roundoff"]), 2)
        with tempfile.TemporaryDirectory() as td, redirect_stdout(io.StringIO()):
            args = ["compare"]
            for name, data in (("hw1", query_run(1)), ("hw10", query_run(10)), ("vm1", vm1), ("vm10", vm10)):
                path = Path(td) / name
                path.write_text(json.dumps(data))
                args.extend(["--"+name, str(path)])
            cb.main(args)
            with self.assertRaises(SystemExit):
                cb.main(args[:-2])
            vm10["b2_warm"]["moving"]["queries"]["Q3_m2"]["errors"].append("timeout")
            path.write_text(json.dumps(vm10))
            with self.assertRaises(SystemExit):
                cb.main(args)

    def test_b2_queries_cover_fixed_and_moving(self):
        fixed = cb.build_b2_queries("/r/large/api/v1", 1_797_500_000_000, 16, 10, False)
        self.assertEqual([q["name"] for q in fixed], ["Q1", "Q2", "Q3"])
        self.assertIn("avalanche_gauge_metric_mmmmm_0_0", fixed[0]["params"]["query"])
        self.assertIn("avalanche_counter_metric_mmmmm_0_0_total", fixed[2]["params"]["query"])
        moving = cb.build_b2_queries("/select/0/prometheus/api/v1", 1_797_500_000_000, 16, 10, True)
        self.assertEqual(len(moving), 8)
        self.assertTrue(all(q["path"].startswith("/select/0/prometheus/api/v1") for q in moving))

    def test_max_rel_diff_and_dict_queries_and_tip_mismatch(self):
        snap_a = {"resultType": "matrix", "result": [
            {"metric": {"instance": "a"}, "values": [[100, "10.0"], [130, "20.0"]]},
        ]}
        snap_b = {"resultType": "matrix", "result": [
            {"metric": {"instance": "a"}, "values": [[100, "10.0"], [130, "20.000000000000004"]]},
        ]}
        snap_ts = {"resultType": "matrix", "result": [
            {"metric": {"instance": "a"}, "values": [[100, "10.0"], [131, "20.0"]]},
        ]}
        snap_nan = {"resultType": "vector", "result": [
            {"metric": {"instance": "a"}, "value": [100, "NaN"]},
        ]}
        snap_num = {"resultType": "vector", "result": [
            {"metric": {"instance": "a"}, "value": [100, "1.0"]},
        ]}
        self.assertEqual(cb.max_rel_diff(snap_a, snap_a), 0.0)
        self.assertLess(cb.max_rel_diff(snap_a, snap_b), 1e-12)
        self.assertEqual(cb.max_rel_diff(snap_a, snap_ts), float("inf"))
        self.assertEqual(cb.max_rel_diff(snap_nan, snap_nan), 0.0)
        self.assertEqual(cb.max_rel_diff(snap_nan, snap_num), float("inf"))
        self.assertIsNone(cb.max_rel_diff(snap_a, snap_nan))

        r1, r10 = query_run(1, "vm"), query_run(10, "vm")
        r10["meta"]["active_tip_ms"] += 1
        cmp = cb.compare_pair(r1, r10)
        self.assertFalse(cmp["active_tip_match"])
        self.assertIn("active_tip_ms", cmp["digest_mismatches"][0])

    def test_export_rejects_bad_identities_lengths_and_points(self):
        start = 1700000000000
        manifest = dict(targets=1, gauges=1, counters=0, series_per_metric=1,
                        rounds=2, seed=1, start_ms=start, end_ms=start+15000)
        metric = {f"label_key_kkkkk_{i}": f"label_val_vvvvv_{i}" for i in range(10)}
        metric.update(__name__=cb.metric_name(0, 1), job="avalanche", instance="avalanche-0:9001",
                      cycle_id="0", series_id="0")
        def values(s):
            return [cb.expected_value(1, 0, 0, s, 0, 1, k, None) for k in range(2)]
        row = dict(metric=metric, timestamps=[start, start+15000], values=values(0))
        def verify(rows):
            body = b"\n".join(json.dumps(r).encode() for r in rows)
            with patch.object(cb.ql, "get", return_value=(200, body)):
                return cb.verify_chunk_export(1, manifest)
        self.assertEqual(verify([row]), 2)
        self.assertEqual(verify([dict(row, timestamps=[t], values=[v])
                                 for t, v in zip(row["timestamps"], row["values"])]), 2)
        for rows in [
            [dict(row, metric=dict(metric, series_id="7"), values=values(7))],
            [dict(row, metric=dict(metric, instance="avalanche-1:9001"))],
            [dict(row, metric=dict(metric, series_id="00"))],
            [dict(row, metric=dict(metric, extra="x"))],
            [dict(row, values=values(0)+[999])], [dict(row, timestamps=[start])],
            [dict(row, timestamps=[start+0.5, start+15000])],
            [dict(row, values=[True, 1])], [dict(row, values=["1","2"])],
            [row, row], [],
        ]:
            with self.assertRaises(RuntimeError):
                verify(rows)

    def test_restart_query_digest_and_drain(self):
        cb.check_restart_queries({"q": "a"*64}, {"q": "a"*64})
        with self.assertRaises(RuntimeError):
            cb.check_restart_queries({"q": "a"*64}, {"q": "b"*64})
        for bad in ({}, {"pending_staging_rows": 1}):
            with self.assertRaises(RuntimeError):
                cb.check_drained(bad)

    def test_replay_requires_actual_acknowledgements(self):
        manifest, receipt = replay_fixture()
        cb.validate_replay(receipt, manifest, 3, 3, vm=False)
        cb.validate_replay(dict(receipt, status_counts={"200": 3}), manifest, 3, 3, vm=True)
        for changes in (dict(status_counts={"200": 3}), dict(status_counts={"204": 2, "429": 1}),
                        dict(status_counts={"204": 2}), dict(status_counts=None), dict(requests_err=1),
                        dict(acked_samples=4), dict(requests_ok=2), dict(requests_planned=2),
                        dict(samples_planned=4), dict(first_request=0), dict(retries=1),
                        dict(requests_dropped_4xx=1), dict(requests_failed_after_retries=1),
                        dict(stopped_by_duration=True), dict(complete=False), dict(manifest_sha256="b"*64),
                        dict(dataset=dict(receipt["dataset"], unique_series=9))):
            with self.subTest(changes=changes), self.assertRaises(RuntimeError):
                cb.validate_replay(dict(receipt, **changes), manifest, 3, 3, vm=False)
        receipt.pop("status_counts")
        with self.assertRaises(RuntimeError):
            cb.validate_replay(dict(receipt, statuses={"204": 3}), manifest, 3, 3, vm=False)

    def test_replica_counts_require_three_storage_nodes(self):
        for engine, key in (("hourwing", "hourwing_label_index_series"), ("vm", "vm_new_timeseries_created_total")):
            nodes = {str(i): {key: 10.0} for i in range(3)}
            self.assertEqual(cb.replica_counts(nodes, engine, 15)["sum"], 30)
            with self.assertRaises(RuntimeError):
                cb.replica_counts(nodes, engine, 16)
            del nodes["2"]
            with self.assertRaises(RuntimeError):
                cb.replica_counts(nodes, engine, 10)

    def test_b3_stale_three_target_corpus_cannot_claim_48(self):
        with tempfile.TemporaryDirectory() as td, patch.object(cb, "run_loadgen_gen") as gen:
            (Path(td)/"b3_meta.json").write_text(json.dumps({"start_ms": 15000, "new_per_period": 75000}))
            with self.assertRaisesRegex(RuntimeError, "new_per_period"):
                cb.main(["b3", "--engine", "hourwing", "--targets", "48", "--corpus-dir", td,
                         "--loadgen", "unused", "--out", str(Path(td)/"out")])
            gen.assert_not_called()

    def test_b1_meta_rejects_stale_anchor_or_shape_before_generation(self):
        with tempfile.TemporaryDirectory() as td, patch.object(cb, "run_loadgen_gen") as gen:
            meta = query_run(1)["meta"]
            path = Path(td) / "b1_meta.json"
            args = ["b1b2", "--engine", "hourwing", "--mode", "same-day", "--scale", "1",
                    "--targets", "1", "--gauges", "1", "--counters", "1", "--spm", "2",
                    "--batch", "2", "--loadgen", "unused", "--corpus-dir", td, "--out", str(Path(td)/"out")]
            for key in ("seed", "wave_starts", "active_tip_ms", "batch", "gauges"):
                path.write_text(json.dumps({**meta, key: 42}))
                with self.subTest(key=key), self.assertRaisesRegex(RuntimeError, key):
                    cb.main(args)
            path.write_text(json.dumps(meta))
            with self.assertRaisesRegex(RuntimeError, "active_start_ms"):
                cb.main(args+["--anchor-ms", str(meta["active_tip_ms"]+15000)])
            gen.assert_not_called()

    def test_verify_rejects_incomplete_samples_even_when_subprocess_succeeds(self):
        with tempfile.TemporaryDirectory() as td, patch.object(cb.subprocess, "run") as proc:
            proc.return_value.returncode = 0
            root = Path(td)
            (root / "manifest.json").write_text('{"unique_series": 2}')
            output = root / "verify.json"
            checks = [dict(ok=True, selector=x, got_samples=2, expected_samples=2) for x in ("a","b")]
            good = dict(series_checked=2, series_ok=2, ok=True, checks=checks)
            for changes in ({"ok": False}, {"series_checked": 1}, {"series_ok": 1},
                            {"checks": checks[:1]}, {"checks": [checks[0]]*2},
                            {"checks": [checks[0], dict(checks[1], got_samples=1)]}):
                output.write_text(json.dumps({**good, **changes}))
                with self.assertRaises(RuntimeError):
                    cb.run_verify(Path("unused"), "unused", root, 2, output)

    def test_manifest_fresh_cached_and_corrupted_payloads(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            payload = root / "payloads.bin"
            payload.write_bytes(struct.pack("<I", 2)+b"ab")
            index = root / "index.bin"
            index.write_bytes(struct.pack("<QII", 0, 2, 1))
            m = dict(format="hourwing-loadgen/1", workload="avalanche-v0.7.0-scraped", targets=1,
                     gauges=1, counters=0, series_per_metric=1, rounds=1, start_ms=15000, end_ms=15000,
                     seed=1, batch=1, churn=None, scrape_interval_ms=15000, target_offset_step_ms=15000,
                     active_series=1, unique_series=1, requests_per_round=1, requests=1, total_samples=1,
                     label_count=10, labels_per_series=15, payload_file_bytes=6, payloads_sha256=cb.sha256_file(payload))
            path = root / "manifest.json"
            def generate():
                return cb.run_loadgen_gen(Path("unused"), root, targets=1, gauges=1, counters=0, spm=1,
                                          rounds=1, desired_start_ms=15000, batch=1)
            with patch.object(cb.subprocess, "run", side_effect=lambda *a, **kw: path.write_text(json.dumps(m))) as proc:
                self.assertEqual(generate(), m)
                self.assertEqual(generate(), m)
                proc.assert_called_once()
            for key in ("targets", "seed", "start_ms", "end_ms", "batch", "rounds", "round_offset",
                        "total_samples", "unique_series", "requests_per_round", "churn"):
                path.write_text(json.dumps({**m, key: 42}))
                with self.subTest(key=key), self.assertRaisesRegex(RuntimeError, key):
                    generate()
            path.write_text(json.dumps(m))
            index.write_bytes(struct.pack("<QII", 0, 2, 2))
            with self.assertRaisesRegex(RuntimeError, "index"):
                generate()
            payload.write_bytes(b"abcdef")
            with self.assertRaisesRegex(RuntimeError, "checksum"):
                generate()

    def test_create_hourwing_clamps_shared_k_to_32(self):
        import json, tempfile
        with tempfile.TemporaryDirectory() as td:
            work = Path(td) / "cluster"
            cb.create_hourwing(work, Path("/bin/true"), tablets=64, memory_mib=8192, threads=4, quota_series=12_000_000)
            cfg = json.loads((work / "cluster.json").read_text())
            self.assertEqual(cfg["tablets"], 64)
            self.assertEqual(cfg["route_key_shared_k"], {"large": 32})

    def test_export_match_batches_and_w1_queries_stay_scoped(self):
        small = cb.export_match_batches("m", 0, targets=2, spm=50)
        self.assertEqual(small, [['m{cycle_id="0"}']])
        large = cb.export_match_batches("m", 9, targets=50, spm=1000)
        self.assertEqual(len(large), 5)
        self.assertEqual(sum(len(b) for b in large), 50)
        self.assertIn('instance="avalanche-0:9001"', large[0][0])
        self.assertIn('instance="avalanche-49:9001"', large[-1][-1])
        qs = dict(cb.w1_representative_queries(16, 9))
        self.assertEqual(set(qs), {"count_g0_last_inst0", "max_g0_last_t0_9", "sum_c0_last_inst0", "count_g0_first_inst0"})
        for expr in qs.values():
            self.assertIn("cycle_id=", expr)
            self.assertIn("instance", expr)

    def test_compare_pair_reports_query_work_deltas(self):
        r1 = query_run(1)
        r10 = query_run(10)
        for r, cand_before, cand_after, pages_after, probes_after, imgs in (
            (r1, 100, 1100, 500, 10, 12),
            (r10, 150, 1180, 510, 10, 36),
        ):
            r["metrics_before_b2"] = {
                "1": {
                    "hourwing_query_candidates_examined_total": cand_before,
                    "hourwing_query_part_pages_read_total": 0,
                    "hourwing_query_label_page_probes_total": 0,
                    "hourwing_query_label_page_skipped_total": 0,
                    "hourwing_query_label_page_faults_total": 0,
                }
            }
            r["metrics_after_b2"] = {
                "1": {
                    "hourwing_query_candidates_examined_total": cand_after,
                    "hourwing_query_part_pages_read_total": pages_after,
                    "hourwing_query_label_page_probes_total": probes_after,
                    "hourwing_query_label_page_skipped_total": 200,
                    "hourwing_query_label_page_faults_total": 5,
                    "hourwing_label_index_paged_images": imgs,
                    "hourwing_storage_retry_ledger_paged_entries": 4000,
                }
            }
        cmp = cb.compare_pair(r1, r10)
        self.assertEqual(cmp["digest_mismatches"], [])
        qw = cmp["query_work"]["b2_warm"]
        self.assertEqual(qw["candidates_examined"]["1x"], 1000)
        self.assertEqual(qw["candidates_examined"]["10x"], 1030)
        self.assertAlmostEqual(qw["candidates_examined"]["growth"], 0.03, places=6)
        self.assertEqual(qw["part_pages_read"]["1x"], 500)
        self.assertEqual(qw["part_pages_read"]["10x"], 510)
        self.assertAlmostEqual(qw["part_pages_read"]["growth"], 0.02, places=6)
        self.assertEqual(qw["label_page_probes"]["growth"], 0.0)
        self.assertEqual(qw["paged_images"], {"1x": 12, "10x": 36})


if __name__ == "__main__":
    unittest.main()
