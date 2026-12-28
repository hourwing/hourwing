"""Offline W3(a) receipts. No listeners, writers or network access."""
from contextlib import redirect_stderr
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs

import alert_traffic_external as probe


START = 1_700_000_000
ENDPOINT = "http://192.0.2.1:8481"
TENANT = "demo:alerts"
CLUSTER = "test-cluster"
BUILD = dict(release="0.1.0", cluster_versions=dict(min=1, max=2), peer_protocol=dict(min=1, max=1))


def encoded(obj):
    return json.dumps(obj, allow_nan=False).encode()


class Replay:
    """Generate real /metrics and status shapes at shared observation boundaries."""

    def __init__(self, plan):
        self.paths = []
        self.schedule = iter(probe.schedule(plan))
        self.queries = {q["name"]: q for q in probe.corpus(START)[1]}
        self.counts = {k: 0 for k in probe.COUNTERS}
        self.counts.update({k: 2**54 + 5 for k in probe.PEER.values()})
        self.counts.update(hourwing_cluster_nodes=3, hourwing_cluster_tablets=16, hourwing_uptime_seconds=900)
        self.status_code = 200

    def status(self):
        nodes = []
        for i in (1, 2, 3):
            activity = {k: self.counts["hourwing_" + k] if i == 1 else 0 for k in probe.ACTIVITY}
            nodes.append(dict(node_id=i, role="all", pid=100 + i, uptime_seconds=900,
                              peer_addr=f"192.0.2.{i}:9100", healthy=True, reachable=True, poisoned=False,
                              draining=False, active_series=(5000 if i != 3 else 4000), build=deepcopy(BUILD),
                              host=dict(memory_total_bytes=16 << 30, vcpus=8, arch="x86_64"), metrics=activity))
        me = dict(node_id=1, role="all", pid=101, healthy=True, storage_poisoned=False,
                  self_monitoring=dict(enabled=False), metrics=nodes[0]["metrics"])
        raft = dict(members=[1, 2, 3], storage_nodes=[1, 2, 3], leader=2, term=3, cluster_version=1,
                    learners=[], expansion=None, pending_removals=[], pending_handoff=False,
                    draining_nodes=[], blocked_reason=None)
        tablets = [dict(scope_group=0, tablet_id=i + 1, slot_start=i * 256, slot_end=i * 256 + 255,
                        primary_node=1 + i % 3, secondary_node=1 + (i + 1) % 3, epoch=5,
                        primary_healthy=True, secondary_healthy=True, primary_lease_valid=True,
                        primary_caught_up=True, secondary_caught_up=True) for i in range(16)]
        route = dict(route_key=TENANT, scope_id=42)
        summary = dict(active_series_by_route=[dict(route, active_series=14000)], total_active_series=14000)
        return dict(status="success", data=dict(mode="product", cluster=CLUSTER, replication_factor=2,
                    allocator="system", nodes=nodes, self=me, raft=raft, tablets=tablets,
                    routes=[route], summary=summary))

    def metrics(self):
        lines = ['hourwing_node_info{role="all",allocator="system",node="1"} 1']
        lines.extend(f"{k} {v}" for k, v in self.counts.items())
        return ("\n".join(lines) + "\n").encode()

    def response(self, name):
        q = self.queries[name]
        groups = {}
        for (key, at), value in sorted(q["expected"].items()):
            groups.setdefault(key, []).append([at, str(value)])
        instant = q["kind"] == "instant"
        rows = [dict(metric=dict(k), **(dict(value=v[0]) if instant else dict(values=v)))
                for k, v in groups.items()]
        return dict(status="success", data=dict(resultType="vector" if instant else "matrix", result=rows))

    def request(self, method, path):
        assert method == "GET"
        self.paths.append(path)
        if path == "/api/v1/status/cluster":
            self.body = encoded(self.status())
        elif path == "/metrics":
            self.body = self.metrics()
        else:
            q, trial, arm, expected = next(self.schedule)
            assert path == f"/r/{TENANT}" + expected
            params = parse_qs(path.split("?", 1)[1])
            assert params["query"] == [q["expr" if arm == "pushdown" else "raw_expr"]]
            self.counts["hourwing_query_requests"] += 1
            self.counts[probe.FINISHED] = self.counts["hourwing_query_requests"]
            self.counts[probe.PEER["verify"]] += 7
            if arm == "pushdown":
                self.counts["hourwing_pushdown_queries_executed"] += 1
                self.counts["hourwing_window_node_batches_total"] += 2
                kind = "rate" if q["name"].startswith(("Q1", "Q3")) else "window"
                self.counts[f"hourwing_storage_{kind}_queries_total"] += 1
                self.counts[probe.PEER["partial"]] += 11
            else:
                # Both a pinned coordinator aggregation and central evaluation read raw data.
                kind = "pushdown" if trial == 1 else "fallback"
                self.counts[f"hourwing_{kind}_queries_executed"] += 1
                self.counts[probe.PEER["raw"]] += 113
            self.body = encoded(self.response(q["name"]))

    def getresponse(self):
        return SimpleNamespace(status=self.status_code, read=lambda limit: self.body[:limit])

    def close(self):
        pass


class AlertTrafficTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.plan = probe.freeze(START, BUILD["release"], "a" * 64, "b" * 64, 2)
        cls.flags = ["--start-s", str(START), "--release", BUILD["release"], "--binary-sha256", "a" * 64,
                     "--config-sha256", "b" * 64, "--trials", "2"]
        cls.live = ["--allow-external-read", "--confirm-isolated-test-cluster", "--endpoint", ENDPOINT,
                    "--tenant", TENANT, "--cluster", CLUSTER, "--preloaded-sha256",
                    cls.plan["dataset"]["rows_sha256"], "--isolation-sha256", "c" * 64]
        with TemporaryDirectory() as tmp:
            p, r = (str(Path(tmp) / name) for name in ("plan", "receipt"))
            replay = Replay(cls.plan)
            with patch.object(probe.http.client, "HTTPConnection", return_value=replay) as connect:
                probe.main(["plan", *cls.flags, "--out", p])
                connect.assert_not_called()
                probe.main(["measure", "--plan", p, *cls.live, "--out", r])
                assert all(call.args == ("192.0.2.1:8481",) for call in connect.call_args_list)
            cls.receipt = json.loads(Path(r).read_bytes())
            cls.paths = replay.paths

    def setUp(self):
        block = patch.object(probe.http.client, "HTTPConnection", side_effect=AssertionError("not offline"))
        self.connect = block.start()
        self.addCleanup(block.stop)
        self.raw = deepcopy(self.receipt)

    def test_full_cli_replay_and_exact_integer_bodies(self):
        with TemporaryDirectory() as tmp:
            p, r, out = [Path(tmp) / name for name in ("p", "r", "out")]
            p.write_bytes(encoded(self.plan))
            r.write_bytes(encoded(self.raw))
            probe.main(["compare", "--plan", str(p), "--receipt", str(r), "--out", str(out)])
            result = json.loads(out.read_bytes())
        self.connect.assert_not_called()
        self.assertNotIn(TENANT, str(self.raw))
        self.assertNotIn("192.0.2.", str(self.raw))
        self.assertEqual(result["reasons"], [])
        self.assertEqual(len(result["queries"]), 8)
        self.assertEqual(result["comparison"]["pairs"], 16)
        self.assertEqual(result["by_kind"]["instant"]["pairs"], 12)
        self.assertEqual(result["by_kind"]["range"]["pairs"], 4)
        self.assertEqual(self.raw["report"], result)
        self.assertEqual(result["fallback_requests"], [])
        self.assertEqual(result["comparison"]["bytes"]["pushdown"]["total"], 16 * 18)
        self.assertEqual(result["comparison"]["bytes"]["ordinary"]["total"], 16 * 120)
        for q in result["queries"].values():
            self.assertEqual(q["comparison"]["bytes"]["ordinary"], dict(partial=0, raw=226, verify=14, total=240))
            self.assertEqual(q["trials"][0]["pushdown"]["bytes"], dict(partial=11, raw=0, verify=7, total=18))
            self.assertEqual(q["trials"][1]["ordinary"]["fallback_queries_executed"], 1)
            self.assertLess(q["trials"][1]["ordinary"]["index"], q["trials"][1]["pushdown"]["index"])
        self.assertEqual(sum("/query_range?" in p for p in self.paths), 8)
        self.assertEqual(sum("/query?" in p for p in self.paths), 24)
        self.assertEqual(self.paths.count("/metrics"), 35)
        self.assertEqual(self.paths.count("/api/v1/status/cluster"), 35)

    def test_schedule_and_ledger_are_not_supplied_by_receipt(self):
        self.assertEqual(self.plan["dataset"]["eval_s"], START + 135)
        self.assertEqual(self.plan["queries"][-1]["times"], [START + i for i in (90, 105, 120, 135)])
        for key, value in (("expr", "1"), ("raw_expr", "1"), ("times", [0]),
                           ("expected_sha256", "0" * 64), ("trials", 1)):
            plan = deepcopy(self.plan)
            plan["queries"][0][key] = value
            del plan["sha256"]
            plan["sha256"] = probe.digest(plan)
            with self.subTest(key=key), self.assertRaises(probe.Invalid):
                probe.checked_plan(plan)
        self.raw["header"]["plan_sha256"] = "c" * 64
        with self.assertRaises(probe.Invalid):
            probe.compare(self.plan, self.raw)

    def test_approval_preload_binding_and_literal_targets_required_before_network(self):
        with TemporaryDirectory() as tmp, redirect_stderr(StringIO()):
            p = Path(tmp) / "plan"
            p.write_bytes(encoded(self.plan))
            args = ["measure", "--plan", str(p), "--out", str(Path(tmp) / "receipt")]
            invalid = [self.live[1:], self.live[:1] + self.live[2:], self.live + ["--tenant", "second"],
                       self.live[:-2], self.live + ["--allow-external-read"]]
            for endpoint in ("http://localhost:8080", "http://127.0.0.1:80", "http://169.254.1.2:80",
                             ENDPOINT + "/write", ENDPOINT + "?a", "https://192.0.2.1:80",
                             "http://user@192.0.2.1:80", "http://[::1]:80"):
                invalid.append([endpoint if s == ENDPOINT else s for s in self.live])
            for tenant in ("", "default", "PLATFORM", "a/../x", "a:*", "a:b:c", "a%2Fb"):
                invalid.append([tenant if s == TENANT else s for s in self.live])
            invalid.append(["f" * 64 if s == self.plan["dataset"]["rows_sha256"] else s for s in self.live])
            for flags in invalid:
                with self.subTest(flags=flags), self.assertRaises(SystemExit):
                    probe.main(args + flags)
            with self.assertRaises(SystemExit):
                probe.main(["measure", "--plan", str(p), "--out", str(p), *self.live])
            self.connect.assert_not_called()

    def test_redirect_or_bad_scope_never_reaches_query(self):
        for status in (302, 200):
            fake = Replay(self.plan)
            fake.status_code = status
            flags = ["wrong-tenant" if s == TENANT else s for s in self.live]
            with TemporaryDirectory() as tmp, patch.object(probe.http.client, "HTTPConnection", return_value=fake):
                p, out = (Path(tmp) / name for name in ("plan", "receipt"))
                p.write_bytes(encoded(self.plan))
                with self.assertRaises(SystemExit):
                    probe.main(["measure", "--plan", str(p), "--out", str(out), *flags])
                self.assertEqual(fake.paths, ["/api/v1/status/cluster"])
                bad = json.loads(out.read_bytes())
                self.assertEqual(bad["events"], [])
                self.assertEqual(probe.compare(self.plan, bad)["evidence"], "missing")

    def test_nonisolated_or_unhealthy_topology_and_wrong_origin(self):
        fake = Replay(self.plan)
        for mutate in (lambda d: d["nodes"][2].update(healthy=False),
                       lambda d: d["summary"].update(total_active_series=3),
                       lambda d: d["self"]["self_monitoring"].update(enabled=True),
                       lambda d: d["tablets"][6].update(primary_lease_valid=False),
                       lambda d: d["routes"].append(dict(route_key="second", scope_id=42)),
                       lambda d: d["nodes"][0].update(peer_addr="localhost:9999")):
            doc = fake.status()
            mutate(doc["data"])
            with self.assertRaises(ValueError):
                probe.cluster_view(encoded(doc), TENANT)
        self.raw["header"]["target"]["host"] = probe.digest("192.0.2.99")
        self.assert_missing(self.raw, "host_or_topology_mismatch")

    def test_collection_retains_failure_even_if_only_postflight_is_bad(self):
        fake = Replay(self.plan)
        metrics = fake.metrics

        def scrape():
            if fake.paths.count("/metrics") == len(self.raw["events"]) + 3:
                del fake.counts[probe.PEER["partial"]]
            return metrics()

        with TemporaryDirectory() as tmp, patch.object(probe.http.client, "HTTPConnection", return_value=fake), \
                patch.object(fake, "metrics", side_effect=scrape):
            p, out = Path(tmp) / "plan", Path(tmp) / "receipt"
            p.write_bytes(encoded(self.plan))
            with self.assertRaises(SystemExit) as failure:
                probe.main(["measure", "--plan", str(p), "--out", str(out), *self.live])
            self.assertEqual(failure.exception.code, 1)
            receipt = json.loads(out.read_bytes())
            self.assertEqual(receipt["report"]["evidence"], "missing")
            receipt["report"] = self.raw["report"]
            self.assert_missing(receipt, "postflight:missing_counter")

    def test_bad_result_shape_time_and_nonfinite_numbers(self):
        fake = Replay(self.plan)
        for q in (self.plan["queries"][0], self.plan["queries"][-1]):
            field = "value" if q["kind"] == "instant" else "values"
            for fault in ("nan", "duplicate", "time", "missing", "warning"):
                data = fake.response(q["name"])
                result = data["data"]["result"]
                sample = result[0][field] if field == "value" else result[0][field][0]
                if fault == "nan":
                    sample[1] = "NaN"
                elif fault == "duplicate":
                    result.append(result[0])
                elif fault == "time":
                    sample[0] += 1
                elif fault == "missing":
                    result[0][field].pop()
                else:
                    data["warnings"] = ["partial"]
                with self.subTest(kind=q["kind"], fault=fault), self.assertRaises(probe.Invalid):
                    probe.answer(data, q)

    def assert_missing(self, receipt, reason):
        report = probe.compare(self.plan, receipt)
        self.assertIsNone(report["comparison"])
        self.assertEqual(report["evidence"], "missing")
        self.assertIn(reason, str(report))
        return report

    def test_equal_wrong_answers_and_missing_matrix_step_are_rejected(self):
        for event in self.raw["events"][:2]:
            event["rows"][0][2] = "999999999"
        self.raw["events"][-1]["rows"].pop()
        report = self.assert_missing(self.raw, "ledger_mismatch")
        for name in ("Q1_rate_multi", "Q3_hist_range"):
            self.assertIsNone(report["queries"][name]["comparison"])
        self.assertEqual(report["queries"]["Q1_rate_multi"]["trials"][0]["pushdown"]["bytes"]["total"], 18)

    def test_each_arm_close_to_ledger_but_not_to_each_other(self):
        for i, factor in enumerate((1.000009, 0.999991)):
            event = self.raw["events"][i]
            row = event["rows"][0]
            row[2] = str(float(row[2]) * factor)
        self.assert_missing(self.raw, "pair_result_mismatch")

    def test_wrong_event_order_mixed_runs_and_work_counts(self):
        for action, reason in (("missing", "missing_request"), ("extra", "wrong_request_count"),
                               ("mixed", "request_mismatch"), ("order", "request_mismatch")):
            receipt = deepcopy(self.raw)
            events = receipt["events"]
            if action == "missing":
                events.pop()
            elif action == "extra":
                events.append(events[0])
            elif action == "mixed":
                receipt["header"]["target"]["endpoint"] = "1" * 64
            else:
                events[0], events[1] = events[1], events[0]
            with self.subTest(action=action):
                self.assert_missing(receipt, reason)

    def test_missing_reset_and_duplicate_counters_are_not_zero(self):
        for bad, reason in ((None, "missing_counter"), (2, "counter_reset"), (False, "invalid_counter")):
            receipt = deepcopy(self.raw)
            metrics = receipt["events"][0]["after"]["metrics"]
            if bad is None:
                del metrics[probe.PEER["verify"]]
            else:
                metrics[probe.PEER["verify"]] = bad
            report = self.assert_missing(receipt, reason)
            row = report["queries"]["Q1_rate_multi"]["trials"][0]["pushdown"]
            self.assertEqual(row["bytes"], dict(partial=11, raw=0, verify=None, total=None))
        body = Replay(self.plan).metrics()
        for line in (probe.PEER["partial"] + " 5", 'hourwing_peer_read_body_bytes_total{kind="other"} 5',
                     "hourwing_query_requests 1.0"):
            with self.assertRaises(probe.Invalid):
                probe.parse_metrics(body + line.encode())

    def test_mixed_or_declined_path_is_separate_and_preserves_discarded_bytes(self):
        m = self.raw["events"][0]["after"]["metrics"]
        m[probe.PEER["raw"]] += 60
        m["hourwing_window_declines_total"] += 1
        report = self.assert_missing(self.raw, "observed_fallback")
        self.assertIn(0, report["fallback_requests"])
        self.assertEqual(report["queries"]["Q1_rate_multi"]["trials"][0]["pushdown"]["bytes"]["total"], 78)

    def test_wrong_storage_operator_and_unverified_or_zero_raw_are_incomparable(self):
        for index, key in ((0, "hourwing_storage_rate_queries_total"), (0, probe.PEER["verify"]),
                           (1, probe.PEER["raw"])):
            receipt = deepcopy(self.raw)
            m = receipt["events"][index]["after"]["metrics"]
            m[key] = receipt["baseline"]["metrics"][key]
            with self.subTest(key=key):
                self.assert_missing(receipt, "observed_unknown")

    def test_interference_including_other_nodes_and_inflight_queries(self):
        for fault, reason in (("idle", "traffic_in_idle_window"), ("peer", "unexpected_cluster_activity"),
                              ("extra", "unexpected_query_count"), ("active", "active_query"),
                              ("write", "unexpected_activity"), ("completion", "missing_completion_counter")):
            receipt = deepcopy(self.raw)
            snap = receipt["events"][0]["after"]
            if fault == "idle":
                receipt["last"]["metrics"][probe.PEER["raw"]] += 1
            elif fault == "peer":
                snap["activity"][1]["query_requests"] += 1
            elif fault in ("active", "completion"):
                if fault == "completion":
                    del snap["metrics"][probe.FINISHED]
                else:
                    snap["metrics"][probe.FINISHED] = 0
            else:
                k = "query_requests" if fault == "extra" else "write_requests"
                snap["activity"][0][k] += 1
                snap["metrics"]["hourwing_" + k] += 1
                if fault == "extra":
                    snap["metrics"][probe.FINISHED] += 1
            with self.subTest(fault=fault):
                self.assert_missing(receipt, reason)

    def test_identity_version_topology_and_uptime_must_be_stable(self):
        for mutate, reason in (
            (lambda s: s["identity"]["nodes"][1]["build"].update(release="0.2.0"), "build_or_process"),
            (lambda s: s["identity"]["nodes"][0].update(pid=777), "identity_or_placement"),
            (lambda s: s["identity"]["nodes"][0].update(hardware="1" * 64), "host_or_topology"),
            (lambda s: s["identity"].update(placement="f" * 64), "identity_or_placement"),
            (lambda s: s["identity"].update(scope=43), "identity_or_placement"),
            (lambda s: s["node"].update(coordinator=2), "counter_identity"),
            (lambda s: s["uptimes"].__setitem__(1, 2), "restart_or_bad_order"),
        ):
            receipt = deepcopy(self.raw)
            mutate(receipt["events"][1]["after"])
            with self.subTest(reason=reason):
                self.assert_missing(receipt, reason)


if __name__ == "__main__":
    unittest.main()
