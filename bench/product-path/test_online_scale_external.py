"""Offline HTTP transcripts for the opt-in online probe. No sockets or processes."""

import copy
from contextlib import redirect_stderr, redirect_stdout
import io
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import online_scale_external as external
from test_online_scale import START, exports, labels, observation, raw

ENDPOINTS = [f"{i}=http://192.0.2.{i}:8428" for i in range(1, 7)]
ADDRESSES = external.endpoints(ENDPOINTS)
# Explicit fixture moves on the existing round-robin observation. Only the
# tablets in the recorded plan move, preserving each old primary as a backup.
PLANS = {
    4: (list(range(1, 17)), list(range(49, 65))),
    5: ([1, 2, 3, *range(17, 26)], list(range(53, 65))),
    6: ([1, 4, 5, *range(26, 33)], list(range(55, 65))),
}


def view(count, total, node=1, expanding=False):
    data = observation([total // count] * count)
    data["cluster"] = "isolated"
    data["self"] = dict(node_id=node, pid=node, healthy=True, storage_poisoned=False,
                        role="all", self_monitoring=dict(enabled=False))
    data["routes"] = [dict(route_key="large", scope_id=42)] if total else []
    if not total:
        data["summary"]["active_series_by_route"] = []
    data["raft"].update(leader=1, term=5, applied_voter_configs=[[1, 2, 3]],
                        draining_nodes=[], removed_nodes=[], pending_removals=[],
                        pending_handoff=False, blocked_reason=None, cluster_version=1)
    if expanding:
        primaries, secondaries = PLANS[count]
        data["raft"]["expansion"] = dict(node=count, kind="expansion",
                                         primaries=primaries, secondaries=secondaries)
    data["tablets"] = observation([0] * 3)["tablets"]
    for t in data["tablets"]:
        t.update(primary_healthy=True, secondary_healthy=True)
        for target in range(4, count + 1):
            primaries, secondaries = PLANS[target]
            if t["tablet_id"] in primaries:
                t.update(primary_node=target, secondary_node=t["primary_node"], epoch=t["epoch"] + 2)
            elif t["tablet_id"] in secondaries:
                t.update(secondary_node=target, epoch=t["epoch"] + 1)
    for n in data["nodes"]:
        i = n["node_id"]
        n.update(peer_addr=f"192.0.2.{i}:9300", role="all", reachable=True, poisoned=False,
                 draining=False, uptime_seconds=100, maintenance=dict(failed=False),
                 disk=dict(state="ok", available_bytes=1024),
                 build=dict(release="0.1.0", cluster_versions=dict(min=1, max=1),
                            peer_protocol=dict(min=1, max=1)))
        for role in ("primary", "secondary"):
            n[role + "_tablets"] = sum(t[role + "_node"] == i for t in data["tablets"])
    return data


def status(data):
    return 200, json.dumps(dict(status="success", data=data)).encode()


def metrics(n):
    return 200, f"hourwing_active_series {n}\n".encode()


def snapshot(count, total):
    for i in range(1, count + 1):
        yield i, "/-/ready", (200, b"")
        yield i, "/api/v1/status/cluster", status(view(count, total, i))
        yield i, "/metrics", metrics(total // count)


def history(count, waves, corrupt=False):
    rows = [raw(i, range(waves)) for i in range(120)]
    rows.extend(raw(i, [3 + 3 * ((i - 120) // 60)]) for i in range(120, 120 + 60 * (count - 3)))
    if corrupt:
        rows[-1]["values"][0] += 1
    for response in exports(rows):
        yield count, "/r/large/api/v1/export?", response


def transcript(corrupt=False):
    yield from snapshot(3, 0)
    yield from snapshot(3, 120)
    for count, wave in ((4, 3), (5, 6), (6, 9)):
        old = 120 + 60 * (count - 4)
        for expanding in (True, True, False):
            yield 1, "/api/v1/status/cluster", status(view(count, old, expanding=expanding))
            if not expanding:
                yield 1, "/metrics", metrics(old // count)
        yield from snapshot(count, old)
        yield from snapshot(count, old + 60)
        yield from history(count, wave + 1, corrupt and count == 5)
        yield from snapshot(count, old + 60)
    yield from history(6, 11)
    yield from snapshot(6, 300)


def inline(load, operation, *args):
    """Pin a write between plan observations and another during each prefix audit."""
    if operation == load.observer.follow:
        def tick(_):
            if len(args[0]["observations"]) == 1:
                load.fixed()
        with patch.object(load.observer.stop, "wait", side_effect=tick):
            return operation(*args)
    if operation == load.audit:
        load.fixed()
    return operation(*args)


class External(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.out = Path(folder.name) / "receipt.json"
        self.argv = ["--external", "--cluster", "isolated", "--release", "0.1.0",
                     "--out", str(self.out), "--series", "120", "--new-series", "60", "--batch", "60"]
        for item in ENDPOINTS:
            self.argv.extend(("--endpoint", item))
        args = SimpleNamespace(cluster="isolated", release="0.1.0", cluster_version=1, join_timeout=2)
        self.observer = external.Observer(args, ADDRESSES, {})

    def inspect(self, data, count=3, total=0, local=0):
        with patch.object(external, "get", side_effect=[(200, b""), status(data), metrics(local)]):
            return self.observer.inspect(1, count, total)

    def test_opt_in_exclusive_output_and_no_local_bootstrap(self):
        with (patch.object(external, "request") as request, redirect_stderr(io.StringIO()),
              patch.object(external.online, "join", side_effect=AssertionError)):
            with self.assertRaises(SystemExit):
                external.main(self.argv[1:])
            self.assertFalse(self.out.exists())
            self.out.write_text("prior receipt")
            with self.assertRaises(FileExistsError):
                external.main(self.argv)
            self.assertEqual(self.out.read_text(), "prior receipt")
            self.out.unlink()
            self.assertEqual(external.main(self.argv + ["--new-series", "61"]), 1)
            request.assert_not_called()

    def test_no_dns_aliases_credentials_loopback_redirects_or_repeated_hosts(self):
        for origin in ("http://localhost:80", "http://127.0.0.2:80", "http://[::1]:80",
                       "http://[::ffff:127.0.0.1]:80", "http://169.254.1.2:80", "http://0.0.0.0:80",
                       "http://[::ffff:192.0.2.1]:9090", "http://192.0.2.1:9001",
                       "http://user@192.0.2.6:80", "http://192.0.2.6:80/?x",
                       "http://[2001:db8::6]example:80", "https://192.0.2.6:80"):
            with self.subTest(origin=origin), self.assertRaises(external.Failure):
                external.endpoints(ENDPOINTS[:5] + ["6=" + origin])
        for items in (ENDPOINTS[:5], ENDPOINTS + ENDPOINTS[:1]):
            with self.assertRaises(external.Failure):
                external.endpoints(items)
        with patch.object(external.http.client, "HTTPConnection") as conn:
            conn.return_value.getresponse.return_value.status = 307
            with self.assertRaises(external.Failure):
                external.get(ADDRESSES[1], "/-/ready")
            conn.return_value.request.assert_called_once_with("GET", "/-/ready")

    def test_reject_bad_identity_version_health_coverage_and_preexisting_tenant(self):
        self.inspect(view(3, 0))
        for change in (
            lambda d: d.update(cluster="different"),
            lambda d: d.update(replication_factor=1),
            lambda d: d["self"].update(node_id=2),
            lambda d: d["self"].update(storage_poisoned=True),
            lambda d: d["self"]["self_monitoring"].update(enabled=True),
            lambda d: d["nodes"][2].update(node_id=1),
            lambda d: d["nodes"][1].update(pid=99),
            lambda d: d["nodes"][1].update(uptime_seconds=2),
            lambda d: d["nodes"][1].update(peer_addr="192.0.2.2:9999"),
            lambda d: d["nodes"][1].update(peer_addr="192.0.2.1:9300"),
            lambda d: d["nodes"][1].update(healthy=False),
            lambda d: d["nodes"][1]["disk"].update(state="critical"),
            lambda d: d["nodes"][1]["maintenance"].update(failed=True),
            lambda d: d["nodes"][1]["build"].update(release="0.1.1"),
            lambda d: d["nodes"][1]["build"]["cluster_versions"].update(min=2),
            lambda d: d["nodes"][1]["build"]["peer_protocol"].update(min=2, max=2),
            lambda d: d["raft"].update(cluster_version=2),
            lambda d: d["raft"].update(term=6),
            lambda d: d["raft"].update(storage_nodes=[True, 2, 3]),
            lambda d: d["raft"].update(learners=[4]),
            lambda d: d["raft"].update(pending_handoff=True),
            lambda d: d["tablets"][0].update(secondary_caught_up=False),
            lambda d: d["tablets"][0].update(secondary_node=1),
            lambda d: d["tablets"][0].update(primary_node=4),
            lambda d: d["tablets"][0].update(slot_end=64),
            lambda d: d["tablets"][0].update(tablet_id=2),
            lambda d: d["nodes"][0].update(primary_tablets=21),
            lambda d: d["routes"].append(dict(route_key="large", scope_id=19)),
            lambda d: d["summary"].update(total_active_series=1),
            lambda d: d["summary"].update(active_series_by_route=None),
        ):
            data = view(3, 0)
            change(data)
            with self.subTest(change=change), self.assertRaises(external.Failure):
                self.inspect(data)
        with self.assertRaisesRegex(external.Failure, "local active"):
            self.inspect(view(3, 0), local=1)

    def test_tenant_identity_counts_and_independent_views(self):
        self.inspect(view(3, 120), total=120, local=40)
        for change in (lambda d: d["summary"]["active_series_by_route"][0].update(active_series=119),
                       lambda d: d["summary"]["active_series_by_route"][0].update(route_key="other"),
                       lambda d: d["nodes"][0].update(active_series=41),
                       lambda d: d["routes"].append(dict(route_key="alias", scope_id=42))):
            data = view(3, 120)
            change(data)
            with self.subTest(change=change), self.assertRaises(external.Failure):
                self.inspect(data, total=120, local=40)
        data = view(3, 120)
        data["routes"][0]["scope_id"] = data["summary"]["active_series_by_route"][0]["scope_id"] = 44
        with self.assertRaisesRegex(external.Failure, "tenant identity"):
            self.inspect(data, total=120, local=40)
        data = view(3, 120, 2)
        data["tablets"][0]["epoch"] += 1
        replies = [r for _, _, r in snapshot(3, 120)]
        replies[4] = status(data)
        with (patch.object(external, "get", side_effect=replies),
              self.assertRaisesRegex(external.Failure, "disagree")):
            self.observer.snapshot(3, 120)

    def test_watch_requires_actual_planned_join_and_write_during_move(self):
        old = self.inspect(view(3, 120), total=120, local=40)
        step = dict(nodes=4, first_id=120, observations=[])
        with (patch.object(external, "get", side_effect=[status(view(4, 120)), metrics(30)]),
              self.assertRaisesRegex(external.Failure, "no observed expansion")):
            self.observer.follow(step, old)
        with (patch.object(external, "get", return_value=status(view(5, 120))),
              self.assertRaisesRegex(external.Failure, "storage member")):
            self.observer.follow(step, old)
        data = view(4, 120, expanding=True)
        for plan in (dict(node=5), dict(kind="rebalance"), dict(primaries=[1] * 16)):
            bad = copy.deepcopy(data)
            bad["raft"]["expansion"].update(plan)
            with (patch.object(external, "get", return_value=status(bad)),
                  self.assertRaises(external.Failure)):
                self.observer.follow(step, old)
        with (patch.object(external, "get", side_effect=[status(data), status(view(3, 120))]),
              patch.object(self.observer.stop, "wait"), self.assertRaisesRegex(external.Failure, "backwards")):
            self.observer.follow(step, old)
        step["observations"] = [dict(phase="expanding", start_ns=i, end_ns=i + 1) for i in (1, 8)]
        for t, code in ((0, 204), (9, 204), (4, 429)):
            waves = [dict(wave=1, nodes=3, batches=[dict(start_ns=t, http=code, first_id=0)])]
            with self.assertRaisesRegex(external.Failure, "no acknowledged"):
                external.overlapping_writes(step, waves)

    def test_advertisement_and_learner_alone_do_not_count(self):
        raft = view(3, 120)["raft"]
        self.assertEqual(external.membership(raft, [1, 2, 3, 4], 4, True), "advertised")
        raft["learners"] = [4]
        self.assertEqual(external.membership(raft, [1, 2, 3, 4], 4, True), "learner")
        with self.assertRaises(external.Failure):
            external.membership(raft, [1, 2, 3, 4], 4, False)
        with self.assertRaises(external.Failure):
            external.membership(raft, [1, 2, 3, 5], 4, True)

    def test_slow_observations_do_not_stop_fixed_waves(self):
        control = Mock()
        job = control.submit.return_value
        job.done.side_effect = [False, False, False, False, False, True, True]
        job.result.return_value = 42
        load = SimpleNamespace(control=control, due=10 * external.NS, fixed=Mock())
        with (patch.object(external, "wait") as wait,
              patch.object(external.time, "monotonic_ns", return_value=9 * external.NS)):
            self.assertEqual(external.Load.during(load, int, "42"), 42)
        control.submit.assert_called_once_with(int, "42")
        self.assertEqual(load.fixed.call_count, 2)
        self.assertEqual(wait.call_count, 3)

    def replay(self, corrupt=False, refusal=None):
        replies = iter(transcript(corrupt))
        posts = []

        def request(address, path, timeout, body=None):
            if body is not None:
                self.assertEqual(path, "/r/large/api/v1/write")
                posts.append(body)
                if refusal is not None:
                    if isinstance(refusal, Exception):
                        raise refusal
                    return refusal, b"private response"
                return 204, b""
            node, prefix, reply = next(replies)
            self.assertEqual(address, ADDRESSES[node])
            self.assertTrue(path.startswith(prefix))
            return reply

        initial = 10 * external.NS
        now = [initial]

        def advance(due):
            now[0] = max(now[0], int(due * external.NS))

        clock = SimpleNamespace(time=lambda: START + 5400, monotonic_ns=lambda: now[0])
        with (patch.object(external, "request", side_effect=request),
              patch.object(external, "time", clock), patch.object(external.mixed, "pause", advance),
              patch.object(external.Load, "during", inline), redirect_stdout(io.StringIO()),
              patch.object(external.online, "join", side_effect=AssertionError),
              patch.object(external.http.client, "HTTPConnection", side_effect=AssertionError)):
            code = external.main(self.argv)
        report = json.loads(self.out.read_text())
        self.assertEqual(report["waves"][0]["batches"][0]["due_ns"], initial)
        self.assertNotIn("private response", self.out.read_text())
        self.assertNotIn("192.0.2.", self.out.read_text())
        if not corrupt and refusal is None:
            self.assertIsNone(next(replies, None))
        return code, report, posts

    def test_cli_checks_every_prefix_then_tail_and_retains_each_batch(self):
        code, result, posts = self.replay()
        self.assertEqual(code, 0, result.get("error"))
        self.assertTrue(result["passed"])
        self.assertEqual(result["client_retries"], 0)
        self.assertEqual(len(posts), 25)
        self.assertEqual(result["verified_points"], 1500)
        self.assertEqual(result["acknowledged_points"], 1500)
        self.assertEqual(result["write_errors"], 0)
        steps = result["additions"]
        self.assertEqual([s["verified_points"] for s in steps], [540, 960, 1380])
        self.assertEqual([s["existing"]["total"] for s in steps], [120, 180, 240])
        self.assertEqual([s["new"]["total"] for s in steps], [60, 60, 60])
        for wave, first, step in zip((3, 6, 9), (120, 180, 240), steps):
            self.assertEqual(step["sample_wave"], wave)
            self.assertEqual(step["primary"]["total"], 64)
            self.assertTrue(step["overlapping_writes"])
            body = external.mixed.wire.write_payload(
                (labels(i), START + wave * 15, wave * 15) for i in range(first, first + 60))
            self.assertEqual(posts.count(body), 1)
        for i, w in enumerate(result["waves"]):
            self.assertEqual(w["wave"], i)
            self.assertEqual([b["http"] for b in w["batches"]], [204, 204])
            self.assertEqual(w["lag_ns"], 0)
        for remove in (lambda d: d["additions"].pop(1),
                       lambda d: d["waves"][3]["batches"].pop(),
                       lambda d: d["additions"][1].update(verified_points=959),
                       lambda d: d["additions"][2].update(overlapping_writes=[])):
            altered = copy.deepcopy(result)
            remove(altered)
            with self.subTest(remove=remove), self.assertRaises(external.Failure):
                external.summarize(altered)

    def test_no_retry_on_refusal_or_transport_failure_and_failed_receipt(self):
        for refusal in (429, 503, TimeoutError("private response")):
            with self.subTest(refusal=refusal):
                code, result, posts = self.replay(refusal=refusal)
                self.assertEqual(code, 1)
                self.assertEqual(result["acknowledged_points"], 0)
                self.assertEqual(result["write_errors"], 2)
                self.assertEqual(len(posts), 2)
                self.assertEqual(len(set(posts)), 2)
                self.assertEqual(result["waves"][0]["batches"][0].get("http"),
                                 refusal if isinstance(refusal, int) else None)
                self.out.unlink()

    def test_readback_mismatch_on_five_cannot_be_hidden_by_six(self):
        code, result, _ = self.replay(corrupt=True)
        self.assertEqual(code, 1)
        self.assertIn("history mismatch through node 5", result["error"])
        self.assertEqual([s["nodes"] for s in result["additions"]], [4, 5])
        self.assertFalse(result["passed"])

    def test_five_node_skew_and_six_node_lateness_are_not_averaged_away(self):
        # Arithmetic fixture for the recorded 889/1000 (-11.1%) low share.
        # The four compensating values are synthetic, not a replacement measurement.
        _, result, _ = self.replay()
        late = copy.deepcopy(result)
        wave = late["waves"][-1]
        self.assertEqual(wave["nodes"], 6)
        batch = wave["batches"][-1]
        batch["end_ns"] = wave["deadline_ns"] + 163_680_000
        batch["latency_ns"] = batch["end_ns"] - batch["due_ns"]
        wave.update(lag_ns=external.lag_ns(wave), lag_ms=163.68)
        external.summarize(late)
        self.assertFalse(late["passed"])
        self.assertEqual(late["max_lag_ms"], 163.68)
        result["additions"][0]["primary"] = external.online.distribution([18, 14, 16, 16])
        external.summarize(result)
        self.assertFalse(result["passed"])
        before = [2111, 1972, 1972, 1972, 1973]
        skew = external.online.cohort_distributions(before, [3000] * 5)
        self.assertTrue(skew["existing"]["within_bounds"])
        self.assertEqual(skew["new"]["total"], 5000)
        self.assertEqual(skew["new"]["ratios"][0], 0.889)
        self.assertFalse(skew["within_bounds"])


if __name__ == "__main__":
    unittest.main()
