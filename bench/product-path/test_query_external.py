"""Offline G7-8 CLI and evidence tests. All HTTP connections are replaced."""
from contextlib import redirect_stderr
from copy import deepcopy
import importlib.util
from io import StringIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch
from urllib.parse import parse_qs

import query_external as ext


spec = importlib.util.spec_from_file_location("query_latency", Path(__file__).with_name("query-latency.py"))
ql = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ql)

ENDPOINT = "http://192.0.2.31:8428"
START = 1_700_000_000_000
DATA = dict(format="hourwing-loadgen/1", workload="avalanche-v0.7.0-scraped", payloads_sha256="a" * 64,
            targets=4, gauges=16, counters=6, series_per_metric=1000, rounds=12, seed=17,
            start_ms=START, end_ms=START + 11 * 15000 + 11250, scrape_interval_ms=15000,
            target_offset_step_ms=3750, active_series=88000, churn=None)
SCHEDULE = dict(concurrency=2, rounds=2, warmup_rounds=1, timeout_ms=60000)


def response(name, query, reverse=False):
    instances = [f"avalanche-{i}:9001" for i in range(4)]
    params = query["params"]
    number = "4.00e0" if reverse else "4"
    if name == "label_values":
        data = instances
    elif name == "series_api":
        data = [{"__name__": "avalanche_gauge_metric_mmmmm_0_11", "job": "avalanche",
                 "instance": inst, "series_id": "5", "cycle_id": "0"} for inst in instances]
    elif query["kind"] == "matrix":
        t = float(params["start"])
        values = []
        while t <= float(params["end"]):
            values.append([t, number])
            t += int(params["step"])
        data = dict(resultType="matrix", result=[dict(metric={}, values=values)])
    else:
        metrics = [{}]
        if name == "rate_by_instance":
            metrics = [dict(instance=inst) for inst in instances]
        elif name == "one_series":
            metrics = [{"__name__": "avalanche_gauge_metric_mmmmm_0_8", "cycle_id": "0",
                        "series_id": "42", "instance": instances[2]}]
        data = dict(resultType="vector",
                    result=[dict(metric=m, value=[float(params["time"]), number]) for m in metrics])
    if reverse:
        (data if isinstance(data, list) else data["result"]).reverse()
    return dict(status="success", data=data)


class ExternalQueryTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.plan = ext.freeze(DATA, SCHEDULE, ql.query_mix)
        self.write("manifest", dict(DATA, command=["secret-path"]))
        self.write("plan", self.plan)
        for module, name in ((ext.http.client, "HTTPConnection"), (ext.socket, "create_connection"),
                             (ql.Cluster, "start"), (ql.subprocess, "run"), (ql, "post")):
            guard = patch.object(module, name, side_effect=AssertionError("unexpected I/O"))
            mock = guard.start()
            self.addCleanup(guard.stop)
            if name == "HTTPConnection":
                self.connect = mock

    def write(self, name, data):
        (self.root / name).write_text(json.dumps(data))

    def read(self, name):
        return json.loads((self.root / name).read_text())

    def cli(self, *args):
        ql.main(["external", *map(str, args)])

    def flags(self, product="hourwing"):
        return ["measure", "--plan", self.root / "plan", "--product", product, "--endpoint", ENDPOINT,
                "--tenant", "acme:bench" if product == "hourwing" else "7:3",
                "--out", self.root / product, "--allow-external-read"]

    def test_cli_reads_only_the_frozen_paths_and_pairs_offline(self):
        self.cli("plan", "--manifest", self.root / "manifest", "--rounds", 2, "--warmup-rounds", 1,
                 "--concurrency", 2, "--timeout-ms", 60000, "--out", self.root / "frozen")
        self.assertEqual(self.read("frozen"), self.plan)
        self.assertNotIn("secret-path", json.dumps(self.plan))
        self.connect.assert_not_called()
        self.assertEqual(self.plan["order"], [name for name, _, _ in ql.query_mix(DATA)]
                         + ["range_sum", "label_values"])
        for product, prefix in (("hourwing", "/r/acme:bench"), ("vm", "/select/7:3/prometheus")):
            calls = []

            def connect(authority, timeout):
                self.assertEqual((authority, timeout), ("192.0.2.31:8428", 60))
                conn = Mock()

                def request(method, path):
                    self.assertEqual(method, "GET")
                    url, raw = path.split("?", 1)
                    params = parse_qs(raw, strict_parsing=True)
                    name, query = next((k, q) for k, q in self.plan["queries"].items()
                                       if url == prefix + q["path"]
                                       and params == {p: [v] for p, v in q["params"].items()})
                    calls.append(name)
                    payload = response(name, query, reverse=product == "vm")
                    conn.getresponse.return_value = Mock(
                        status=200, read=Mock(return_value=json.dumps(payload, sort_keys=product == "vm").encode()))
                conn.request.side_effect = request
                return conn

            self.connect.side_effect = connect
            self.cli(*self.flags(product))
            self.assertEqual(calls, [name for name in self.plan["order"] for _ in range(6)])
            raw = (self.root / product).read_text()
            self.assertNotIn("192.0.2.31", raw)
            self.assertNotIn(prefix, raw)
            cell = self.read(product)["cells"]["series_api"]
            self.assertEqual(len(cell["warmup"]), 2)
            self.assertEqual([row["id"] for row in cell["measured"]], [0, 1, 2, 3])
            self.assertEqual(cell["summary"]["measured"]["valid"], 4)
        self.connect.reset_mock()
        self.connect.side_effect = AssertionError("compare opened a connection")
        self.cli("compare", "--hourwing", self.root / "hourwing", "--vm", self.root / "vm",
                 "--out", self.root / "report")
        self.connect.assert_not_called()
        report = self.read("report")
        self.assertFalse(report["gate_evaluated"])
        self.assertEqual(set(report["cells"]), set(self.plan["order"]))
        for name, cell in report["cells"].items():
            self.assertEqual(cell["observed_results"], "equal", name)
            self.assertTrue(cell["complete"], name)
            self.assertEqual(cell["family"], "label_lookup" if name in ("series_api", "label_values")
                             else "promql")
            self.assertEqual(cell["hourwing_minus_vm_p99_ms"] is None,
                             name in ("rate_by_instance", "rate_pushdown", "range_rate"))
            for product in ("hourwing", "vm"):
                self.assertEqual(cell[product]["measured"]["valid"], 4)
                self.assertEqual(cell[product]["warmup"]["valid"], 2)
                self.assertGreater(cell[product]["measured"]["latency_ms"]["p99"], 0)

    def test_explicit_approval_target_tenant_and_new_output_required(self):
        args = self.flags()
        invalid = [args[:-1], args[:-1] + ["--allow-external"], args + ["--endpoint", ENDPOINT],
                   args + ["--tenant=second"], args + ["--rounds", "1"]]
        for value in ("http://secret@192.0.2.31:8428", ENDPOINT + "/api/v1/write", ENDPOINT + "?secret",
                      "http://127.0.0.1:8428", "http://example.invalid:8080", "http://192.0.2.31"):
            invalid.append([value if a == ENDPOINT else a for a in args])
        for tenant in ("", "../other", "platform", "default", "test%2Fwrite", "a:b:c"):
            invalid.append([tenant if a == "acme:bench" else a for a in args])
        for tenant in ("-1", "4294967296", "multitenant", "0/../admin"):
            invalid.append([tenant if a == "7:3" else a for a in self.flags("vm")])
        for flags in invalid:
            with self.subTest(flags=flags), redirect_stderr(StringIO()) as err, self.assertRaises(SystemExit) as cm:
                self.cli(*flags)
            self.assertNotIn("secret", err.getvalue() + str(cm.exception))
        self.write("hourwing", "preserved")
        with self.assertRaises(SystemExit):
            self.cli(*args)
        self.assertEqual(self.read("hourwing"), "preserved")
        self.connect.assert_not_called()

    def test_even_rehashed_file_cannot_supply_arbitrary_request(self):
        for key, value in (("path", "/api/v1/write"), ("params", {"query": "vector(0)"})):
            plan = deepcopy(self.plan)
            plan["queries"]["metric_sum"][key] = value
            del plan["sha256"]
            plan["sha256"] = ext.digest(plan)
            self.write("plan", plan)
            with self.assertRaisesRegex(SystemExit, "frozen query_mix"):
                self.cli(*self.flags())
        with self.assertRaisesRegex(ext.Invalid, "duplicate_key"):
            ext.decode('{"x":1,"x":2}')
        self.connect.assert_not_called()

    def test_validates_generator_and_schedule_and_skips_absent_counters(self):
        for patch_data in (dict(churn={}), dict(end_ms=START), dict(target_offset_step_ms=1),
                           dict(active_series=1), dict(payloads_sha256=""), dict(targets=True)):
            with self.assertRaises(ext.Invalid):
                ext.freeze(dict(DATA, **patch_data), SCHEDULE, ql.query_mix)
        for key, value in (("concurrency", 0), ("rounds", -1), ("warmup_rounds", -1), ("timeout_ms", True)):
            with self.assertRaises(ext.Invalid):
                ext.freeze(DATA, {**SCHEDULE, key: value}, ql.query_mix)
        plan = ext.freeze(dict(DATA, counters=4, active_series=80000), SCHEDULE, ql.query_mix)
        self.assertIn("rate_by_instance", plan["order"])
        self.assertNotIn("rate_pushdown", plan["order"])
        self.assertNotIn("range_rate", plan["order"])
        self.assertEqual(set(plan["omitted"]), {"range_rate", "rate_pushdown"})
        self.assertIn("range_sum", plan["order"])
        self.assertEqual(plan["queries"]["series_api"]["params"]["start"], "1700000000.000")

    def test_every_response_is_checked_including_population_and_time_grid(self):
        for name, problem in (("metric_sum", "unexpected_timestamp"), ("range_sum", "missing_points"),
                              ("one_series", "unexpected_series"), ("series_api", "duplicate_result"),
                              ("label_values", "unexpected_population"), ("regex_set", "invalid_value"),
                              ("range_rate", "unexpected_result_type"), ("rate_by_instance", "unexpected_cardinality")):
            query = self.plan["queries"][name]
            payload = response(name, query)
            data = payload["data"]
            if name == "metric_sum":
                data["result"][0]["value"][0] += 1
            elif name == "range_sum":
                data["result"][0]["values"].pop()
            elif name == "one_series":
                data["result"][0]["metric"]["series_id"] = "99"
            elif name == "series_api":
                data[1] = data[0]
            elif name == "label_values":
                data[1] = "foreign"
            elif name == "regex_set":
                data["result"][0]["value"][1] = "NaN"
            elif name == "range_rate":
                data["resultType"] = "vector"
            else:
                data["result"].pop()
            with self.subTest(name=name), self.assertRaisesRegex(ext.Invalid, problem):
                ext.answer(json.dumps(payload), query, DATA)

    def test_timeout_redirect_partial_and_invalid_json_do_not_count_as_latency(self):
        plan = ext.freeze(DATA, dict(SCHEDULE, concurrency=1, warmup_rounds=0, rounds=1), ql.query_mix)
        self.write("plan", plan)
        outcomes = [(302, b"private"), (429, b"secret"), (200, b"{"), (200, b'{"status":"error"}'),
                    (200, b'{"status":"success","isPartial":true}'),
                    (200, b'{"status":"success","warnings":["truncated"]}'),
                    (200, b'{"status":"success","data":[]}'),
                    (503, b'{"status":"error","errorType":"timeout"}'), (200, TimeoutError())]
        errors = ["http", "http", "malformed_response", "api_error", "partial_or_warning",
                  "partial_or_warning", "missing_result", "timeout", "timeout"]
        connections = []
        for status, body in outcomes:
            conn = Mock()
            reply = conn.getresponse.return_value
            reply.status = status
            if isinstance(body, Exception):
                reply.read.side_effect = body
            else:
                reply.read.return_value = body
            connections.append(conn)
        self.connect.side_effect = connections
        self.cli(*self.flags())
        receipt = self.read("hourwing")
        self.assertNotIn("secret", json.dumps(receipt))
        for name, error, conn in zip(plan["order"], errors, connections):
            stats = receipt["cells"][name]["summary"]["measured"]
            self.assertEqual(stats["errors"], {error: 1}, name)
            self.assertEqual(stats["timeouts"], int(error == "timeout"))
            self.assertEqual(stats["valid"], 0)
            self.assertIsNone(stats["latency_ms"]["p99"])
            conn.request.assert_called_once()
            conn.close.assert_called_once()
        self.assertEqual(self.connect.call_count, len(plan["order"]))

    def receipt(self, product, plan=None):
        plan = plan or self.plan
        cells = {}
        for name, query in plan["queries"].items():
            answer = ext.answer(json.dumps(response(name, query)), query, DATA)
            def rows(latencies):
                return [dict(id=i, status=200, elapsed_ns=t * 1_000_000, answer=answer.copy())
                        for i, t in enumerate(latencies)]
            cells[name] = dict(warmup=rows([500, 600]),
                               measured=rows([1, 4, 2, 3] if product == "hourwing" else [1, 6, 3, 5]),
                               summary={"measured": {"latency_ms": {"p99": 1234}}})
        return dict(format="hourwing-query-receipt/1", plan=plan, target_sha256=ext.digest(product),
                    gate_evaluated=False, product=product, cells=cells)

    def test_compare_recomputes_each_cell_without_warmups_or_failed_samples(self):
        hw, vm = self.receipt("hourwing"), self.receipt("vm")
        del vm["cells"]["series_api"]
        vm["cells"]["one_series"]["measured"].pop()
        vm["cells"]["range_sum"]["measured"][1] = dict(id=1, status=None, error="timeout", elapsed_ns=10**11)
        vm["cells"]["label_values"]["warmup"].clear()
        report = ext.compare(hw, vm, ql.query_mix)["cells"]
        self.assertEqual(report["metric_sum"]["hourwing_minus_vm_p99_ms"], -2)
        self.assertEqual(report["metric_sum"]["vm"]["measured"]["latency_ms"],
                         {"p50": 3, "p95": 6, "p99": 6})
        self.assertEqual(report["series_api"]["observed_results"], "missing")
        self.assertEqual(report["series_api"]["vm"]["measured"]["missing"], 4)
        self.assertEqual(report["one_series"]["vm"]["measured"]["missing"], 1)
        self.assertEqual(report["range_sum"]["vm"]["measured"]["latency_ms"]["p99"], 5)
        self.assertEqual(report["range_sum"]["vm"]["measured"]["timeouts"], 1)
        self.assertEqual(report["label_values"]["vm"]["warmup"]["missing"], 2)
        for name in ("series_api", "one_series", "range_sum", "label_values"):
            self.assertFalse(report[name]["complete"])
            self.assertIsNone(report[name]["hourwing_minus_vm_p99_ms"])

    def test_later_drift_and_changed_labels_remain_distinct_from_semantic_differences(self):
        hw, vm = self.receipt("hourwing"), self.receipt("vm")
        for name in ("metric_sum", "series_api"):
            query = self.plan["queries"][name]
            changed = response(name, query)
            if name == "metric_sum":
                changed["data"]["result"][0]["value"][1] = "4.01"
            else:
                changed["data"][0]["job"] = "another-job"
            answer = ext.answer(json.dumps(changed), query, DATA)
            rows = vm["cells"][name]["measured"]
            for row in (rows[-1:] if name == "metric_sum" else rows):
                row["answer"] = answer
        cells = ext.compare(hw, vm, ql.query_mix)["cells"]
        self.assertEqual(cells["metric_sum"]["observed_results"], "unstable")
        self.assertEqual(cells["series_api"]["observed_results"], "different")
        self.assertEqual(cells["range_rate"]["observed_results"], "equal")
        self.assertEqual(cells["range_rate"]["semantics"], "native_rate")
        for name in ("metric_sum", "series_api", "range_rate"):
            self.assertIsNone(cells[name]["hourwing_minus_vm_p99_ms"])

    def test_incompatible_inputs_duplicate_and_malformed_samples_rejected(self):
        hw = self.receipt("hourwing")
        for data, schedule in ((dict(DATA, payloads_sha256="b" * 64), SCHEDULE),
                               (dict(DATA, start_ms=START + 1, end_ms=DATA["end_ms"] + 1), SCHEDULE),
                               (DATA, dict(SCHEDULE, concurrency=1)), (DATA, dict(SCHEDULE, rounds=3))):
            vm_plan = ext.freeze(data, schedule, ql.query_mix)
            with self.assertRaisesRegex(ext.Invalid, "different dataset"):
                ext.compare(hw, self.receipt("vm", vm_plan), ql.query_mix)
        with self.assertRaisesRegex(ext.Invalid, "unexpected receipt"):
            ext.compare(hw, hw, ql.query_mix)
        for bad in (dict(id=0), dict(id=True), dict(status=500), dict(elapsed_ns=0),
                    dict(answer=dict(sha256="f" * 64, entries=1, points=0))):
            vm = self.receipt("vm")
            vm["cells"]["metric_sum"]["measured"][1].update(bad)
            with self.assertRaises(ext.Invalid):
                ext.compare(hw, vm, ql.query_mix)

    def test_nearest_rank_p99_is_not_the_maximum_or_a_request_count(self):
        shape = dict(entries=1, points=1)
        rows = [dict(id=i, status=200, elapsed_ns=(i + 1) * 1_000_000, answer=dict(shape, sha256="a" * 64))
                for i in range(100)]
        self.assertEqual(ext.stats(rows, 100, 60000, shape)["latency_ms"], dict(p50=50, p95=95, p99=99))


if __name__ == "__main__":
    unittest.main()
