"""Offline fixtures for G8-6. Never contact a server or read a live node tree."""

import copy
import hashlib
import json
from pathlib import Path
import struct
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import scale_handoff as probe


def encoded(value):
    return json.dumps(value).encode()


def address(node):
    return f"192.0.2.{node}:9300"


def checkpoint(layout, count, total):
    peers = [dict(node=i, pid=100 + i, address_sha256=hashlib.sha256(address(i).encode()).hexdigest())
             for i in range(1, count + 1)]
    return dict(phase="settled", plan=None, peers=peers, layout=layout, leader=1, term=4, scope_id=2,
                active=[total // count] * count,
                primaries=[sum(p == i for p, _, _ in layout) for i in range(1, count + 1)])


def online():
    layout = [[i % 3 + 1, (i + 1) % 3 + 1, 7] for i in range(64)]
    prev = checkpoint(layout, 3, 120)
    result = dict(replication_factor=2, tablets=64, route_key="large", cluster_version=1,
                  build=dict(release="0.1.0"), series=120, new_series_per_addition=60,
                  loaded=prev, additions=[], passed=False)
    start = 1
    for target in (4, 5, 6):
        share = 64 // target
        plan = dict(node=target, kind="expansion", primaries=list(range(start, start + share)),
                    secondaries=list(range(65 - share, 65)))
        start += share
        layout = copy.deepcopy(layout)
        for i in plan["primaries"]:
            p, _, epoch = layout[i - 1]
            layout[i - 1] = [target, p, epoch + 2]
        for i in plan["secondaries"]:
            p, _, epoch = layout[i - 1]
            layout[i - 1] = [p, target, epoch + 1]
        first = sum(prev["active"])
        before, after = checkpoint(layout, target, first), checkpoint(layout, target, first + 60)
        polls = []
        for j, phase in enumerate(("waiting", "advertised", "learner", "expanding", "expanding", "settled")):
            t = (target - 4) * 1000 + 100 * j
            old = prev["primaries"] + ([0] if j else [])
            polls.append(dict(phase=phase, start_ns=t, end_ns=t + 30,
                              primaries=old if j < 4 else before["primaries"],
                              active=prev["active"] + ([0] if j else []) if j < 4 else before["active"]))
        result["additions"].append(dict(nodes=target, first_id=first, end_id_exclusive=first + 60,
                                         observations=polls, plan=plan, before=before, after=after))
        prev = after
    return result


def bound(receipt, rows=(), **overrides):
    raw = encoded(receipt)
    params = dict(experiment="trial-17", cluster_name="isolated", online_sha256=probe.sha(raw))
    params.update(overrides)
    return probe.report(raw, rows, **params)


def status(view, node=2):
    count = len(view["peers"])
    ids = list(range(1, count + 1))
    nodes = [dict(node_id=i, pid=100 + i, peer_addr=address(i), healthy=True, reachable=True,
                  maintenance=dict(failed=False), build=dict(release="0.1.0"),
                  active_series=view["active"][i - 1], primary_tablets=view["primaries"][i - 1],
                  active_wal_segment=3, closed_wal_segments=0,
                  disk=dict(total_bytes=1234567890123, available_bytes=1)) for i in ids]
    tablets = [dict(tablet_id=i, primary_node=p, secondary_node=s, epoch=e, primary_healthy=True,
                    secondary_healthy=True, primary_lease_valid=True, primary_caught_up=True,
                    secondary_caught_up=True) for i, (p, s, e) in enumerate(view["layout"], 1)]
    return dict(mode="product", cluster="isolated", replication_factor=2, nodes=nodes, tablets=tablets,
                summary=dict(total_active_series=sum(view["active"])),
                self=dict(node_id=node, pid=100 + node, role="all", healthy=True, storage_poisoned=False),
                raft=dict(storage_nodes=ids, members=ids[:3], learners=ids[3:], expansion=None,
                          leader=1, term=4, cluster_version=1, draining_nodes=[], removed_nodes=[]),
                routes=[dict(route_key="large", scope_id=2)])


class Timing(unittest.TestCase):
    def test_distinct_events_and_conservative_poll_windows(self):
        report = bound(online())
        self.assertTrue(report["record_only"])
        self.assertNotIn("passed", report)
        self.assertEqual([s["to_nodes"] for s in report["steps"]], [4, 5, 6])
        for i, step in enumerate(report["steps"]):
            self.assertNotIn("gap", step)
            times = step["timing"]
            tick = i * 1000
            self.assertIsNone(times["startup_ns"])
            self.assertEqual(times["first_seen_phase"], "advertised")
            for field, lo, hi in (("first_seen_poll", 100, 130), ("learner_admission", 100, 230),
                                  ("last_primary_handoff", 300, 430), ("plan_cleared", 400, 530),
                                  ("settled_poll", 500, 530), ("final_dual_coverage", 300, 530)):
                self.assertEqual(times[field], dict(lower_ns=tick + lo, upper_ns=tick + hi,
                                                    uncertainty_ns=hi - lo))
            self.assertEqual(times["admission_to_last_primary"], probe.interval(70, 330))
            self.assertEqual(times["admission_to_final_dual"], probe.interval(70, 430))
            self.assertEqual(times["first_seen_to_last_primary"], probe.interval(170, 330))
            self.assertEqual(times["max_poll_gap_ns"], 70)
            self.assertEqual(times["max_poll_duration_ns"], 30)
            self.assertEqual(times["last_incomplete_primary_poll"], probe.interval(tick + 300, tick + 330))
            self.assertEqual(times["first_complete_primary_poll"], probe.interval(tick + 400, tick + 430))
            self.assertFalse(times["durable_watermarks_audited"])
            self.assertEqual(len(step["samples"]["pre_join"]), i + 3)
            self.assertTrue(all(r["retained_bytes"] is None for r in step["samples"]["settled"]))

    def test_no_previous_negative_poll_no_invented_bound(self):
        run = online()
        del run["additions"][0]["observations"][:4]
        times = bound(run)["steps"][0]["timing"]
        self.assertIsNone(times["learner_admission"]["lower_ns"])
        self.assertIsNone(times["last_primary_handoff"]["lower_ns"])
        self.assertIsNone(times["admission_to_last_primary"]["upper_ns"])
        self.assertIsNone(times["first_seen_to_last_primary"])
        self.assertIsNone(times["final_dual_coverage"]["uncertainty_ns"])

    def test_plan_or_poll_evidence_cannot_be_inferred(self):
        for mutate in (
            lambda step: step["observations"].pop(),
            lambda step: step["observations"].__delitem__(slice(3, 5)),
            lambda step: step["observations"][1].update(start_ns=15),
            lambda step: step["observations"][2].update(end_ns=False),
            lambda step: step["observations"][3].update(phase="waiting"),
            lambda step: step["observations"][4].update(primaries=[16, 16, 15, 17]),
            lambda step: step["plan"].update(kind="rebalance"),
            lambda step: step["plan"].update(node=5),
            lambda step: step["before"]["layout"][0].__setitem__(2, 7),
            lambda step: step["before"]["peers"][0].update(pid=999),
            lambda step: step["before"]["peers"][2].update(node=2),
            lambda step: step["before"]["layout"].pop(),
        ):
            with self.subTest(change=mutate):
                run = online()
                mutate(run["additions"][0])
                step = bound(run)["steps"][0]
                self.assertIsNone(step["timing"])
                self.assertIn("gap", step)

    def test_step_order_and_clock_reset(self):
        run = online()
        run["additions"][1]["observations"][0].update(start_ns=300)
        self.assertIsNone(bound(run)["steps"][1]["timing"])
        run["additions"].pop(0)
        self.assertTrue(all(step["timing"] is None for step in bound(run)["steps"]))

    def test_single_observed_step_does_not_fill_in_later_steps(self):
        run = online()
        run["additions"] = run["additions"][:1]
        del run["additions"][0]["after"]
        first, second, third = bound(run)["steps"]
        self.assertIsNotNone(first["timing"])
        self.assertEqual(first["gap"], "missing after")
        self.assertTrue(all(step["timing"] is None and "gap" in step for step in (second, third)))

    def test_published_join_seconds_only_bound_the_whole_operation(self):
        receipt = (Path(__file__).resolve().parents[2] /
                   "docs/evidence/2026-12-12-online-scale-receipts.json").read_bytes()
        result = probe.report(receipt, section="steady_15s")
        self.assertEqual([s["timing"]["join_s"] for s in result["steps"]], [10.532, 7.646, 9.621])
        time = result["steps"][0]["timing"]
        self.assertIsNone(time["last_primary_handoff"])
        self.assertIsNone(time["admission_to_last_primary"]["lower_ns"])
        self.assertGreaterEqual(time["admission_to_last_primary"]["upper_ns"], 10532500000)
        with self.assertRaises(probe.Gap):
            probe.report(receipt)
        with self.assertRaises(probe.Gap):
            probe.report(b'{"stages":[],"stages":[]}')

    def test_steady_duration_and_invalid_join_are_not_handoff(self):
        for seconds in (None, True, 0, -1, "10"):
            receipt = dict(stages=[dict(nodes=3, join_s=None), dict(nodes=4, duration_s=8, join_s=seconds)])
            self.assertIsNone(probe.report(encoded(receipt))["steps"][0]["timing"])


class LocalInventory(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.work = Path(tmp.name).resolve()
        self.root = self.work / "data"
        self.store = self.root / "node-2"
        self.store.mkdir(parents=True)
        self.run = online()
        self.data = status(self.run["loaded"])
        self.args = SimpleNamespace(node=2, target=4, phase="pre_join", http_port=8428,
                                    cluster="isolated", experiment="trial-17", data_dir=self.root)
        self.identity = dict(format=1, node=2, manifest=dict(cluster="isolated", tablets=64,
                             peers={str(i): address(i) for i in (1, 2, 3)}))
        (self.root / "tablet-identity.json").write_bytes(encoded(self.identity))
        (self.root / "tablet-enrolled").write_bytes(b"hourwing-tablet-v1\n")
        (self.root / "raft-state.json").write_bytes(b"r" * 65536)
        self.locks = [self.root / "tablet-process.lock", self.store / "tablet-pool.lock"]
        for lock in self.locks:
            lock.touch()
        self.pack = self.store / "catalog-0000000000000002-0000000000000001.hwc"
        self.pack.write_bytes(b"pack")
        root = b"HWTBMAN2" + struct.pack("<QQII", 2, 9, 0, 1)
        root += struct.pack("<QQQQ", 2, 1, 0, 4) + struct.pack("<QQQQ", 2, 1, 4, 1)
        (self.store / "MANIFEST").write_bytes(root + bytes(4))
        self.wal = self.store / "wal-0000000000000003.log"
        self.wal.write_bytes(b"w" * 128)
        self.part = self.store / "l0-0000000000000001.part"
        with self.part.open("wb") as f:
            f.seek(65536)
            f.write(b"x")
        self.metrics = (b"hourwing_storage_l0_parts 1\nhourwing_storage_l1_parts 0\n"
                        b"hourwing_disk_total_bytes 1234567890123\nhourwing_disk_available_bytes 1\n")
        self.responses = []

        def get(port, method, path):
            self.assertEqual((port, method), (8428, "GET"))
            if path == "/metrics":
                return 200, self.metrics
            self.assertEqual(path, "/api/v1/status/cluster")
            data = self.responses.pop(0) if self.responses else self.data
            return 200, encoded(dict(status="success", data=data))

        http = patch.object(probe.cluster, "http_request", side_effect=get)
        self.http = http.start()
        self.addCleanup(http.stop)
        # Replace Linux /proc with two open-descriptor links in the temporary tree.
        self.fds = self.work / "fd"
        self.fds.mkdir()
        for i, lock in enumerate(self.locks):
            (self.fds / str(i)).symlink_to(lock)
        original = Path.iterdir

        def iterdir(path):
            if str(path).startswith("/proc/"):
                self.assertEqual(str(path), "/proc/102/fd")
                return original(self.fds)
            self.assertEqual(path, self.store)
            return original(path)

        listing = patch.object(Path, "iterdir", iterdir)
        listing.start()
        self.addCleanup(listing.stop)

    def test_cli_real_file_stats_and_offline_report(self):
        out = self.work / "sample.json"
        args = ["sample", "--experiment", "trial-17", "--cluster", "isolated", "--target", "4",
                "--node", "2", "--http-port", "8428", "--phase", "pre_join",
                "--data-dir", str(self.root), "--out", str(out)]
        self.assertEqual(probe.main(args), 0)
        self.assertEqual(self.http.call_count, 4)
        online = self.work / "online.json"
        online.write_bytes(encoded(self.run))
        offline = ["report", "--online", str(online), "--experiment", "trial-17", "--cluster", "isolated",
                   "--online-sha256", probe.sha(online.read_bytes()), "--sample", str(out),
                   "--out", str(self.work / "report.json")]
        self.assertEqual(probe.main(offline), 0)
        with self.assertRaises(FileExistsError):
            probe.main(offline)
        self.assertEqual(self.http.call_count, 4)
        report = (self.work / "report.json").read_text()
        self.assertNotIn(str(self.work), report + out.read_text())
        self.assertNotIn(address(2), report + out.read_text())
        step = json.loads(report)["steps"][0]
        row = step["samples"]["pre_join"][1]
        files = [self.part, self.pack, self.store / "MANIFEST", self.wal]
        self.assertEqual(row["retained_bytes"], sum(f.stat().st_blocks * 512 for f in files))
        self.assertEqual(row["apparent_bytes"], sum(f.stat().st_size for f in files))
        self.assertEqual(row["categories"]["parts"]["apparent"], 65537)
        self.assertEqual(row["categories"]["catalog"]["files"], 2)
        self.assertIsNone(step["samples"]["pre_join"][0]["retained_bytes"])
        with self.assertRaises(probe.Gap):
            probe.main(args[:-1] + [str(self.store / "receipt.json")])
        self.assertFalse((self.store / "receipt.json").exists())

    def test_missing_files_or_changed_process_leave_no_partial_amount(self):
        for path in (self.part, self.pack, self.wal, self.root / "tablet-enrolled",
                     self.root / "raft-state.json", self.fds / "1"):
            with self.subTest(name=path.name):
                saved = self.work / "held"
                path.rename(saved)
                self.assertIsNone(probe.sample(self.args)["categories"])
                saved.rename(path)
        self.identity["node"] = 1
        (self.root / "tablet-identity.json").write_bytes(encoded(self.identity))
        self.assertIn("identity", probe.sample(self.args)["gap"])

    def test_wrong_host_or_changing_checkpoint(self):
        self.data["self"]["node_id"] = 1
        self.assertIn("gap", probe.sample(self.args))
        self.data["self"]["node_id"] = 2
        changed = copy.deepcopy(self.data)
        changed["nodes"][0]["pid"] += 1
        self.responses = [self.data, changed]
        self.assertIn("changed", probe.sample(self.args)["gap"])
        self.metrics += b"hourwing_storage_l0_parts 1\n"
        self.assertIsNone(probe.sample(self.args)["categories"])

    def test_links_unfinished_files_and_unreadable_files_do_not_contribute(self):
        extra = self.store / "l1-0000000000000002.part"
        extra.symlink_to(self.root / "raft-state.json")
        self.assertIn("gap", probe.sample(self.args))
        extra.unlink()
        (self.store / "MANIFEST.tmp").write_bytes(b"unfinished")
        self.assertIn("gap", probe.sample(self.args))
        (self.store / "MANIFEST.tmp").unlink()
        with patch.object(probe, "inventory", side_effect=PermissionError("sensitive path")):
            self.assertEqual(probe.sample(self.args)["gap"], "PermissionError")
        self.pack.write_bytes(b"shorter or longer")
        incomplete = probe.sample(self.args)
        self.assertIn("catalog", incomplete["gap"])
        entry = bound(self.run, [incomplete])["steps"][0]["samples"]["pre_join"][1]
        self.assertIsNone(entry["retained_bytes"])
        self.assertIn("inventory", entry["gap"])

    def test_binding_mismatch_and_duplicates_are_not_repaired_by_position(self):
        row = probe.sample(self.args)
        self.assertNotIn("gap", row)

        def check(rows, **kwargs):
            step = bound(self.run, rows, **kwargs)["steps"][0]
            self.assertIsNotNone(step["timing"])
            self.assertTrue(all(n["retained_bytes"] is None
                                for group in step["samples"].values() for n in group))

        check([row], experiment="another")
        check([row], cluster_name="another")
        check([row], online_sha256=None)
        check([row], online_sha256="0" * 64)
        check([row, row])
        for change in (dict(node=1), dict(phase="settled"), dict(target=5), dict(checkpoint=None),
                       dict(peer=dict(row["peer"], pid=123)), dict(categories={}), dict(node=True)):
            check([dict(row, **change)])
        changed = copy.deepcopy(row)
        changed["categories"]["parts"]["allocated"] = -512
        check([changed])
        self.run["loaded"]["active"] = [41, 39, 40]
        check([row])

    def test_post_insert_not_reused_as_next_pre_join_or_as_settled(self):
        self.data = status(self.run["additions"][0]["after"])
        self.args.phase = "post_insert"
        row = probe.sample(self.args)
        row["local_window_ns"] = 10 ** 18  # A node-local duration cannot shift any join interval.
        report = bound(self.run, [row])
        first, second = report["steps"][:2]
        self.assertIsNotNone(first["samples"]["post_insert"][1]["retained_bytes"])
        self.assertIsNone(first["samples"]["settled"][1]["retained_bytes"])
        self.assertIsNone(second["samples"]["pre_join"][1]["retained_bytes"])
        self.assertEqual(first["timing"], bound(self.run)["steps"][0]["timing"])
        mislabeled = dict(row, phase="pre_join", target=5)
        self.assertIsNone(bound(self.run, [mislabeled])["steps"][1]["samples"]["pre_join"][1]["retained_bytes"])
        self.args.phase = "settled"
        self.assertIsNone(bound(self.run, [probe.sample(self.args)])["steps"][0]
                          ["samples"]["settled"][1]["retained_bytes"])


if __name__ == "__main__":
    unittest.main()
