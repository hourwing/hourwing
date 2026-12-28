"""Offline G8-3 regressions. No server, subprocess or network."""

import importlib.util
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("online", Path(__file__).with_name("online-scale.py"))
online = importlib.util.module_from_spec(spec)
spec.loader.exec_module(online)
START = 1_800_000_000


def observation(active):
    count = len(active)
    ids = list(range(1, count + 1))
    tablets = [dict(tablet_id=i + 1, scope_group=0, slot_start=64 * i, slot_end=64 * i + 63,
                    epoch=7, primary_node=ids[i % count], secondary_node=ids[(i + 1) % count],
                    primary_lease_valid=True, primary_caught_up=True, secondary_caught_up=True)
               for i in range(64)]
    nodes = [dict(node_id=i, pid=i, healthy=True, active_series=n,
                  primary_tablets=sum(t["primary_node"] == i for t in tablets),
                  secondary_tablets=sum(t["secondary_node"] == i for t in tablets))
             for i, n in enumerate(active, 1)]
    route = dict(route_key="large", scope_id=42, active_series=sum(active))
    return dict(mode="product", replication_factor=2, nodes=nodes, tablets=tablets,
                raft=dict(storage_nodes=ids, members=ids[:3], learners=ids[3:], expansion=None),
                summary=dict(total_active_series=sum(active), active_series_by_route=[route]))


def labels(index):
    return dict(__name__="dashboard_requests_total", id=str(index),
                instance=str(index % 20), namespace=str(index % 4))


def raw(index, waves):
    return dict(metric=labels(index), timestamps=[(START + w * 15) * 1000 for w in waves],
                values=[w * 15 for w in waves])


def exports(rows):
    return [(200, b"".join(json.dumps(row).encode() + b"\n" for row in rows
                           if row["metric"]["instance"] == str(group))) for group in range(20)]


class OnlineScale(unittest.TestCase):
    def setUp(self):
        self.cluster = SimpleNamespace(http={i: 9000 + i for i in range(1, 7)},
                                       procs={i: SimpleNamespace(pid=i) for i in range(1, 7)})

    def test_each_addition_inherits_previous_ids_and_exports_each_ack(self):
        args = SimpleNamespace(series=120, batch=20, new_series=60, period=5, qps=2)
        # Two warmups and one wave per timed phase. Only the steady 4/5/6 phases add IDs.
        stages = [(dict(join_s=1 if w in (3, 5, 7) else None, read_ms=[], write_ms=[],
                        late_waves=0), w + 1) for w in range(2, 9)]
        replies = [(200, json.dumps({"status": "success", "data": observation([n] * count)}))
                   for count, n in ((4, 30), (4, 45), (5, 36), (5, 48), (6, 40), (6, 50))]
        rows = [raw(i, range(9)) for i in range(120)]
        rows += [raw(i, [4 + 2 * ((i - 120) // 60)]) for i in range(120, 300)]
        with (patch.object(online, "stage", side_effect=stages) as stage,
              patch.object(online.time, "time", return_value=START + 5400),
              patch.object(online, "verify_replicas", return_value=64),
              patch.object(online.latency, "get", side_effect=replies + exports(rows)),
              patch.object(online.latency, "post", return_value=(204, b"")) as post):
            result = online.run(self.cluster, args)
        self.assertEqual([c.kwargs["expected_active"] for c in stage.call_args_list],
                         [120, 120, 120, 180, 180, 240, 240])
        self.assertEqual(result["verified_points"], 1260)
        self.assertEqual(result["acknowledged_points"], 1260)
        self.assertTrue(result["g8_3"]["within_bounds"])
        steps = result["g8_3"]["additions"]
        self.assertEqual([(s["nodes"], s["first_id"], s["end_id_exclusive"], s["sample_wave"])
                          for s in steps], [(4, 120, 180, 4), (5, 180, 240, 6), (6, 240, 300, 8)])
        self.assertEqual([s["existing"]["total"] for s in steps], [120, 180, 240])
        self.assertEqual([s["new"]["mean"] for s in steps], [15, 12, 10])
        self.assertEqual(post.call_count, 12 + 9)
        for call, first in zip(post.call_args_list[12:], range(120, 300, 20)):
            wave = 4 + 2 * ((first - 120) // 60)
            body = online.mixed.wire.write_payload(
                (labels(i), START + wave * 15, wave * 15) for i in range(first, first + 20))
            self.assertEqual(call.args[1:], ("/r/large/api/v1/write", body))

    def measure(self, before, after):
        with (patch.object(online, "status", side_effect=[before, after]),
              patch.object(online, "verify_replicas", return_value=64),
              patch.object(online.latency, "post", return_value=(204, b""))):
            return online.measure_addition(self.cluster, 4, 400, 40, 20, START, 4)

    def test_even_totals_cannot_hide_new_skew_and_order_is_by_node_id(self):
        after = observation([110] * 4)
        before = observation([110, 90, 100, 100])
        before["nodes"].reverse()
        step = self.measure(before, after)
        self.assertTrue(step["existing"]["within_bounds"])
        self.assertEqual(step["existing"]["ratios"], [1.1, 0.9, 1, 1])
        self.assertEqual(step["new"]["active_series"], [0, 20, 10, 10])
        self.assertEqual(step["new"]["ratios"], [0, 2, 1, 1])
        self.assertFalse(step["within_bounds"])
        self.assertFalse(online.distribution([89999, 110001, 100000, 100000])["within_bounds"])

    def test_both_cohorts_must_pass(self):
        step = self.measure(observation([111, 89, 100, 100]), observation([121, 99, 110, 110]))
        self.assertTrue(step["new"]["within_bounds"])
        self.assertFalse(step["within_bounds"])

    def test_missing_duplicate_or_inconsistent_observations(self):
        for change in (lambda d: d["nodes"].pop(), lambda d: d["nodes"][1].update(node_id=1),
                       lambda d: d["nodes"][0].pop("active_series"),
                       lambda d: d["nodes"][0].update(active_series=109),
                       lambda d: d["nodes"][0].update(primary_tablets=15),
                       lambda d: d.update(replication_factor=1),
                       lambda d: d["raft"].update(expansion={"target": 4}),
                       lambda d: d["tablets"][0].update(secondary_caught_up=False),
                       lambda d: d["tablets"][0].update(epoch=8),
                       lambda d: d["summary"].update(total_active_series=880),
                       lambda d: d["summary"]["active_series_by_route"][0].update(route_key="other")):
            after = observation([110] * 4)
            change(after)
            with self.subTest(change=change), self.assertRaises(RuntimeError):
                self.measure(observation([100] * 4), after)
        with self.assertRaisesRegex(RuntimeError, "cannot attribute"):
            self.measure(observation([100] * 4), observation([99, 121, 110, 110]))

    def test_durable_pairs_independently_required(self):
        data = observation([100] * 4)
        storage = {i: dict(node=i, pid=i, poisoned=False, active_series=100,
                           active_series_by_scope={"42": 100}, tablets=[]) for i in range(1, 5)}
        for t in data["tablets"]:
            for role in ("primary", "secondary"):
                storage[t[role + "_node"]]["tablets"].append(
                    dict(tablet=t["tablet_id"], epoch=7, role=role, durable=8, committed=8))
        with (tempfile.TemporaryDirectory() as folder,
              patch.object(online, "status", return_value=data),
              patch.object(online, "peer_status", side_effect=lambda _, i, port: {"storage": storage[i]})):
            self.cluster.work = Path(folder)
            self.cluster.procs = {i: self.cluster.procs[i] for i in storage}
            (Path(folder) / "layout.json").write_text(json.dumps({"peer": {i: i for i in storage}}))
            self.assertEqual(online.primary_snapshot(self.cluster, 4, 400)[2], 64)
            with patch.dict(storage[1], active_series_by_scope={"43": 100}):
                with self.assertRaisesRegex(RuntimeError, "inconsistent peer"):
                    online.primary_snapshot(self.cluster, 4, 400)
            with patch.dict(storage[1]):
                del storage[1]["active_series"]
                with self.assertRaisesRegex(RuntimeError, "incomplete"):
                    online.primary_snapshot(self.cluster, 4, 400)
            storage[1]["tablets"][0]["durable"] = 9
            with self.assertRaisesRegex(RuntimeError, "uncommitted"):
                online.primary_snapshot(self.cluster, 4, 400)

    def test_missing_duplicate_or_wrong_cohort_in_raw_history(self):
        rows = [raw(i, range(9)) for i in range(20)] + [raw(20, [4]), raw(21, [6])]
        for tail in ([], [raw(22, [8])] * 2, [raw(22, [6])], [raw(22, [8, 8])],
                     [raw(23, [8])], [dict(raw(22, [8]), values=[0])]):
            with (self.subTest(tail=tail), self.assertRaises(RuntimeError),
                  patch.object(online.latency, "get", side_effect=exports(rows + tail))):
                online.verify_history(1, 20, START, 9, new_series=1, added_waves=[4, 6, 8])

    def test_incomplete_or_duplicated_first_write_waves(self):
        for waves in ([], [4, 6], [4, 4, 8], [4, 6, 9]):
            with (self.subTest(waves=waves), self.assertRaisesRegex(RuntimeError, "first-write"),
                  patch.object(online.latency, "get", side_effect=AssertionError)):
                online.verify_history(1, 20, START, 9, new_series=1, added_waves=waves)

    def test_cli_keeps_the_receipt_on_imbalance(self):
        step = self.measure(observation([110, 90, 100, 100]), observation([110] * 4))
        result = {"g8_3": {"within_bounds": step["within_bounds"], "additions": [step]}}
        with tempfile.TemporaryDirectory() as folder:
            out = Path(folder) / "receipt.json"
            argv = ["online-scale.py", "unused", "--new-series", "40", "--batch", "20",
                    "--out", str(out)]
            with (patch("sys.argv", argv), patch.object(online.latency, "Cluster"),
                  patch.object(online, "run", return_value=result),
                  self.assertRaisesRegex(SystemExit, "outside")):
                online.main()
            self.assertEqual(json.loads(out.read_text()), result)

    def test_no_overfilled_batch_or_retry(self):
        with (patch.object(online, "primary_snapshot", return_value=([100] * 4, (), 64)),
              patch.object(online.latency, "post", return_value=(429, b"quota")) as post):
            with self.assertRaises(ValueError):
                online.measure_addition(self.cluster, 4, 400, 39, 20, START, 4)
            post.assert_not_called()
            with self.assertRaisesRegex(RuntimeError, "429"):
                online.measure_addition(self.cluster, 4, 400, 40, 20, START, 4)
            self.assertEqual(post.call_count, 1)

    def test_fixed_id_mode_keeps_load_and_reports_missing_evidence(self):
        args = SimpleNamespace(series=20, batch=20, period=5, qps=2)
        stages = [(dict(join_s=None, late_waves=0), w + 1) for w in range(2, 9)]
        with (patch.object(online, "stage", side_effect=stages),
              patch.object(online.time, "time", return_value=START + 5400),
              patch.object(online.latency, "post", return_value=(204, b"")) as post,
              patch.object(online.latency, "get", side_effect=exports([raw(i, range(9)) for i in range(20)]))):
            result = online.run(self.cluster, args)
        self.assertEqual(post.call_count, 2)
        self.assertEqual(result["verified_points"], 180)
        self.assertIsNone(result["g8_3"]["within_bounds"])
        self.assertIn("--new-series", result["g8_3"]["missing_evidence"])


if __name__ == "__main__":
    unittest.main()
