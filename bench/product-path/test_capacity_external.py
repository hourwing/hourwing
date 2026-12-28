"""Exercise the external capacity entry point without sockets, processes or servers."""
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import json
from pathlib import Path
import struct
import subprocess
import tempfile
import unittest
from unittest.mock import Mock, patch

import capacity
import capacity_external as external


URLS = [f"http://192.0.2.{n}:8428" for n in (1, 2, 3)]
WRITES = [url + "/r/large/api/v1/write" for url in URLS]
NAME = "count_g0_last_inst0"


def status(node, written=False):
    build = dict(release="0.1.0", cluster_versions=dict(min=1, max=1), peer_protocol=dict(min=1, max=1))
    nodes = [dict(node_id=i, peer_addr=f"private-peer-{i}", pid=i + 10, role="all", healthy=True,
                  reachable=True, poisoned=False, draining=False, primary_tablets=21 + (i == 1),
                  secondary_tablets=21 + (i == 2), disk=dict(state="ok", available_bytes=2**40),
                  build=build.copy()) for i in (1, 2, 3)]
    tablets = [dict(tablet_id=i + 1, epoch=1, scope_group=0, slot_start=64*i, slot_end=64*i + 63,
                    primary_node=i % 3 + 1, secondary_node=(i + 1) % 3 + 1,
                    primary_healthy=True, secondary_healthy=True, primary_lease_valid=True,
                    primary_caught_up=True, secondary_caught_up=True) for i in range(64)]
    return dict(cluster="private-cluster", mode="product", replication_factor=2,
                self=dict(node_id=node, role="all", healthy=True, storage_poisoned=False, pid=node + 10),
                raft=dict(members=[1, 2, 3], storage_nodes=[1, 2, 3], learners=[], expansion=None,
                          draining_nodes=[], pending_removals=[], pending_handoff=False, leader=1,
                          applied_voter_configs=[[1, 2, 3]], blocked_reason=None, term=8, cluster_version=1),
                nodes=nodes, tablets=tablets,
                routes=[dict(route_key="large", scope_id=3)] if written else [],
                summary=dict(active_series_by_route=[
                    dict(route_key="large", scope_id=3, active_series=7)] if written else []))


def corpus(root):
    # Two rounds of seven series, four requests per round. The short last
    # request goes back to node one, as does the first of the next round.
    payload = struct.pack("<I", 1) + b"x"
    (root / "payloads.bin").write_bytes(payload * 8)
    (root / "index.bin").write_bytes(b"".join(
        struct.pack("<QII", i * len(payload), 1, n) for i, n in enumerate([2, 2, 2, 1] * 2)))
    manifest = dict(format="hourwing-loadgen/1", workload="avalanche-v0.7.0-scraped",
                    targets=1, gauges=1, counters=0, series_per_metric=7, batch=2, rounds=2, seed=1,
                    start_ms=1700000000000, end_ms=1700000015000, target_offset_step_ms=15000,
                    scrape_interval_ms=15000, churn=None, active_series=7, unique_series=7, requests=8,
                    requests_per_round=4, total_samples=14, payload_file_bytes=40,
                    payloads_sha256=external.bench.sha256_file(root / "payloads.bin"))
    (root / "manifest.json").write_text(json.dumps(manifest))
    return manifest


def replay(m):
    return dict(kind="replay", dataset=m, url=WRITES[0], urls=WRITES, order="shards",
                manifest_sha256=m["payloads_sha256"], concurrency=4, rate_target_samples_per_s=10.0,
                requests_planned=8, requests_ok=8, requests_err=0, first_request=0, first_errors=[],
                samples_planned=14, acked_samples=14, acked_samples_per_s=10.0, complete=True,
                stopped_by_duration=False, retries=0, requests_dropped_4xx=0,
                requests_failed_after_retries=0, status_counts={"204": 8}, latency_ms=dict(count=8, p99=2.0),
                route_acks={url: dict(requests_ok=n, acked_samples=s)
                            for url, n, s in zip(WRITES, (4, 2, 2), (6, 4, 4))})


def query(url):
    snap = dict(resultType="vector", result=[dict(metric={}, value=[1700000015, "7"])])
    stats = dict(requests=10, results_checked=10, statuses={"200": 10}, errors=[], latency_ms=dict(p99=3))
    return dict(tool="hourwing-loadgen query", url=url, check_results="exact",
                qps_target=2.0, duration_s=5.0, warmup_s=0.0,
                overall=stats, queries={NAME: dict(stats, reference=snap,
                    first_result=dict(sha256=external.bench.result_digest(snap), result_type="vector", entries=1))})


def export_rows():
    labels = {f"label_key_kkkkk_{i}": f"label_val_vvvvv_{i}" for i in range(10)}
    labels.update(__name__="avalanche_gauge_metric_mmmmm_0_0", cycle_id="0",
                  job="avalanche", instance="avalanche-0:9001")
    return [dict(metric=dict(labels, series_id=str(i)), timestamps=[1700000000000, 1700000015000],
                 values=[v, v]) for i, v in enumerate((98, 48, 88, 79, 89, 96, 50))]


class ExternalCapacity(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.out = self.root / "receipt.json"
        self.binary = self.root / "hourwing-loadgen"
        self.binary.write_bytes(b"offline placeholder")
        self.manifest = corpus(self.root)
        self.argv = ["--external", "--cluster", "private-cluster", "--release", "0.1.0",
                     "--loadgen", str(self.binary), "--dataset", str(self.root), "--rate", "10",
                     "--out", str(self.out)]
        for i in (3, 1, 2):
            self.argv += ["--endpoint", f"{i}={URLS[i - 1]}"]
        self.before = [status(n) for n in (1, 2, 3)]
        self.after = [status(n, True) for n in (1, 2, 3)]
        self.rows = export_rows()
        self.write = replay(self.manifest)
        self.reads = [query(url) for url in URLS]
        self.metrics = dict.fromkeys(capacity.REQUIRED_METRICS, 0)
        self.metrics["hourwing_memory_target_bytes"] = capacity.MIB
        self.console = StringIO()
        for owner, key in [(external.http.client, "HTTPConnection"), (subprocess, "run"),
                           (capacity, "run_cluster")]:
            p = patch.object(owner, key)
            self.addCleanup(p.stop)
            setattr(self, key, p.start())

    def invoke(self, stage=None):
        def response(body):
            return Mock(status=200, read=Mock(return_value=body))

        def replies(states):
            for state in states:
                yield response(b"ready")
                yield response(json.dumps(dict(status="success", data=state)).encode())
                yield response("".join(f"{k} {v}\n" for k, v in self.metrics.items()).encode())

        self.HTTPConnection.return_value.getresponse.side_effect = [
            *replies(self.before), response(b"\n".join(json.dumps(r).encode() for r in self.rows)),
            *replies(self.after)]
        self.run.side_effect = [
            proc if isinstance(proc, (Exception, subprocess.CompletedProcess))
            else subprocess.CompletedProcess([], 0, json.dumps(proc).encode(), b"private-stderr")
            for proc in [self.write, *self.reads]]
        with redirect_stdout(self.console), redirect_stderr(self.console):
            if stage:
                with self.assertRaises(SystemExit) as exc:
                    capacity.main(self.argv)
                self.assertNotEqual(exc.exception.code, 0)
                self.console.write(str(exc.exception))
            else:
                capacity.main(self.argv)
        self.run_cluster.assert_not_called()
        data = self.out.read_text()
        for private in ("192.0.2.", "private-", self.root.name, "http://"):
            self.assertNotIn(private, data + self.console.getvalue())
        result = json.loads(data)
        self.assertEqual(result["stage"], stage or "done")
        self.assertIs(result["completed"], stage is None)
        self.assertIs(result["gate_evaluated"], False)
        self.assertIs(result["restart_tested"], False)
        self.assertNotIn("passed", result)
        return result

    def test_real_cli_arguments_acks_and_exhaustive_live_readback(self):
        result = self.invoke()
        self.assertEqual(result["environment"], "external")
        self.assertEqual(result["verified_points"], 14)
        self.assertEqual([r["acked_samples"] for r in result["write"]["nodes"].values()], [6, 4, 4])
        self.assertEqual(sum(cell["results_checked"] for cell in result["read"].values()), 30)
        calls = [c.args[0] for c in self.run.call_args_list]
        self.assertEqual(calls[0], [str(self.binary.resolve()), "replay", "--dir", str(self.root),
                                     "--urls", ",".join(WRITES), "--order", "shards",
                                     "--concurrency", "4", "--max-retries", "0", "--rate", "10"])
        self.assertEqual([c[1:4] for c in calls[1:]], [["query", "--url", url] for url in URLS])
        for cmd in calls[1:]:
            self.assertEqual(cmd[cmd.index("--check-results") + 1], "exact")
            self.assertFalse(Path(cmd[cmd.index("--queries") + 1]).exists())
        self.assertTrue(all(c.kwargs["capture_output"] for c in self.run.call_args_list))
        origins = [c.args[0] for c in self.HTTPConnection.call_args_list]
        self.assertEqual(set(origins), {u[7:] for u in URLS})
        self.assertTrue(all(c.args[0] == "GET" for c in self.HTTPConnection.return_value.request.call_args_list))
        self.assertIn("/r/large/api/v1/export?", self.HTTPConnection.return_value.request.call_args_list[9].args[1])

    def test_reject_missing_node_before_work(self):
        self.argv = self.argv[:-2]
        self.invoke("configuration")
        self.HTTPConnection.assert_not_called()
        self.run.assert_not_called()

    def test_duplicate_hosts_ids_and_invalid_origins(self):
        for item in ("1=" + URLS[1], "2=" + URLS[0] + "/", "2=http://192.0.2.1:8000",
                     "2=http://[::ffff:c000:201]:8428", "2=http://[2001:db8::2]extra:80",
                     "2=http://127.0.0.1:8428", "2=http://[::1]:80",
                     "2=http://localhost:8428", "2=http://192.0.2.2", "2=https://192.0.2.2:8428",
                     "2=http://192.0.2.2:8428?q=x", "2=http://192.0.2.2:8428/api"):
            with self.subTest(item=item), self.assertRaises(external.Failure):
                external.endpoints(["1=" + URLS[0], "3=" + URLS[2], item])

    def test_bad_credentials_and_argument_errors_do_not_echo_input(self):
        self.argv[-1] = "2=http://private-user:private-token@192.0.2.2:8428"
        self.invoke("configuration")
        with redirect_stderr(self.console), self.assertRaises(SystemExit) as err:
            capacity.main(self.argv[1:] + ["--bogus=private-token"])
        self.assertEqual(err.exception.code, 2)
        self.assertNotIn("private-", self.console.getvalue())
        self.run_cluster.assert_not_called()
        self.HTTPConnection.assert_not_called()

    def test_preflight_rejects_missing_member(self):
        self.before[1]["nodes"].pop()
        self.assertEqual(self.invoke("preflight")["node"], 2)
        self.run.assert_not_called()

    def test_bad_identity_build_topology_and_prior_route(self):
        self.before[0]["self"]["node_id"] = 2
        self.before[1]["nodes"][2]["build"]["release"] = "0.2.0"
        self.before[2]["raft"]["cluster_version"] = 2
        broken = [*self.before, status(1, True)]
        for key, value in (("primary_lease_valid", False), ("secondary_node", 1),
                           ("secondary_caught_up", False), ("tablet_id", 2), ("slot_end", 64),
                           ("scope_group", 1), ("secondary_node", 3)):
            state = status(1)
            state["tablets"][0][key] = value
            broken.append(state)
        for n, state in enumerate(broken):
            with self.subTest(case=n), self.assertRaises(external.Failure):
                external.topology(state, n + 1 if n < 3 else 1,
                                  Mock(cluster="private-cluster", release="0.1.0"), None)

    def test_high_disk_level_prevents_replay(self):
        self.before[0]["nodes"][2]["disk"]["state"] = "high"
        self.invoke("preflight")
        self.run.assert_not_called()

    def test_joint_consensus_prevents_replay(self):
        self.before[0]["raft"]["applied_voter_configs"].append([1, 2, 4])
        self.invoke("preflight")
        self.run.assert_not_called()

    def test_redirect_is_not_followed_or_logged(self):
        response = Mock(status=307)
        self.HTTPConnection.return_value.getresponse.return_value = response
        with self.assertRaisesRegex(external.Failure, "^HTTP 307$"):
            external.get(URLS[0], "/-/ready")
        self.HTTPConnection.assert_called_once()
        response.read.assert_not_called()
        self.HTTPConnection.return_value.close.assert_called_once()

    def test_existing_output_cannot_trigger_replay_or_be_overwritten(self):
        self.out.write_text("original")
        with self.assertRaises(SystemExit):
            capacity.main(self.argv)
        self.assertEqual(self.out.read_text(), "original")
        self.HTTPConnection.assert_not_called()
        self.run.assert_not_called()

    def test_preflight_disagreeing_views_never_write(self):
        self.before[2]["tablets"][0]["epoch"] += 1
        self.invoke("preflight")
        self.run.assert_not_called()

    def test_preflight_missing_metric_never_writes(self):
        self.metrics.pop("hourwing_tablet_maintenance_failed")
        self.invoke("preflight")
        self.run.assert_not_called()

    def test_corrupt_corpus_stops_before_network(self):
        (self.root / "payloads.bin").write_bytes(b"x")
        self.invoke("dataset")
        self.HTTPConnection.assert_not_called()
        self.run.assert_not_called()

    def test_failed_replay_does_not_disclose_cli_output_or_retry(self):
        self.write = subprocess.CompletedProcess([], 1, b"private-stdout", b"private-stderr")
        self.assertIn("exited 1", self.invoke("replay")["error"])
        self.assertEqual(self.run.call_count, 1)

    def test_missing_route_acks_fail_despite_complete_global_total(self):
        self.write["route_acks"].pop(WRITES[1])
        self.invoke("replay")
        self.assertEqual(self.run.call_count, 1)

    def test_partial_or_misrouted_replay_cannot_pass(self):
        for bad in (dict(acked_samples=13), dict(retries=1), dict(complete=False),
                    dict(status_counts={"200": 8}), dict(urls=WRITES[::-1]),
                    dict(route_acks={url: dict(requests_ok=2, acked_samples=4) for url in WRITES})):
            with self.subTest(fields=list(bad)), patch.object(external, "loadgen", return_value={**self.write, **bad}):
                with self.assertRaises((external.Failure, RuntimeError)):
                    external.replay(Mock(dataset=self.root, writers=4, rate=10), dict(enumerate(URLS, 1)), self.manifest)

    def test_incomplete_read_fails_even_on_exit_zero(self):
        self.reads[1]["queries"][NAME]["results_checked"] = 9
        self.assertEqual(self.invoke("query")["node"], 2)

    def test_wrong_answer_even_with_consistent_digest_fails(self):
        cell = self.reads[0]["queries"][NAME]
        cell["reference"]["result"][0]["value"][1] = "6"
        cell["first_result"]["sha256"] = external.bench.result_digest(cell["reference"])
        self.invoke("query")

    def test_missing_point_fails_full_audit(self):
        self.rows[2]["values"].pop()
        self.rows[2]["timestamps"].pop()
        self.invoke("export")

    def test_topology_change_after_write_fails(self):
        for state in self.after:
            state["raft"]["term"] += 1
        self.invoke("postflight")

    def test_same_count_on_different_scopes_fails(self):
        self.after[2]["routes"][0]["scope_id"] = 4
        self.after[2]["summary"]["active_series_by_route"][0]["scope_id"] = 4
        self.invoke("postflight")

    def test_explicit_local_path_stays_local(self):
        def complete(args, report):
            report.update(within_deadlines=True, read={}, write={}, ack_samples_s=1)
        self.run_cluster.side_effect = complete
        with redirect_stdout(self.console):
            capacity.main([str(self.binary), "--out", str(self.out)])
        self.run_cluster.assert_called_once()
        args = self.run_cluster.call_args.args[0]
        self.assertEqual((args.series, args.batch, args.waves, args.writers), (200000, 20000, 2, 4))
        result = json.loads(self.out.read_text())
        self.assertTrue(result["passed"])
        self.assertNotIn("environment", result)
        self.HTTPConnection.assert_not_called()
        self.run.assert_not_called()
