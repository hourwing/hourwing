# SPDX-License-Identifier: Apache-2.0
"""Offline V2 drill fixtures. Only stub callbacks, local files and the actual audit CLI."""

from contextlib import redirect_stderr, redirect_stdout
import copy
import hashlib
import io
import json
from pathlib import Path
import struct
import tempfile
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

import backup_cut_audit as audit
from wire import field, snappy_literal, varint


RED = "private-red"
BLUE = "private-blue:app"
TS = 1_800_000_000_000


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def encode(value):
    return json.dumps(value, separators=(",", ":")).encode()


def receipt_bytes(receipt):
    # online.py cut saves sorted, pretty JSON, unlike the Rust digest of K.
    return (json.dumps(receipt, sort_keys=True, indent=2) + "\n").encode()


def receipt(cut_id):
    k = {
        "cluster_identity_digest": "2" * 64,
        "cluster_version": 1,
        "catalog_version": 31,
        "barrier_log_id": {"term": 9, "node_id": 2, "index": 81},
        "membership_log_id": {"term": 5, "node_id": 1, "index": 46},
        "membership_digest": "3" * 64,
        "catalog_digest": "4" * 64,
        "active_node_ids": [1, 2, 3],
        "topology_digest": "5" * 64,
    }
    digest = sha(b"hourwing-backup-v2:cut-point-k\n" + encode(k))
    nodes = [dict(node_id=n, snapshot_dir=f"private-snapshot-{n}", generation=6,
                  owner=dict(node_id=n, nonce=f"{n:032x}"), files=9, bytes=4096,
                  cut_point_sha256=digest, complete_sha256=str(n) * 64,
                  tablet_table_sha256="c" * 64, has_cluster_meta=True,
                  cluster_meta_sha256="d" * 64) for n in k["active_node_ids"]]
    return dict(format="hourwing-online-v2", cut_id=cut_id, attempt="a" * 32,
                cluster="private-cluster", cluster_identity_sha256="2" * 64,
                source_ca_sha256="1" * 64,
                source_leaf_spki_sha256_by_node={str(i): str(i) * 64 for i in (1, 2, 3)},
                rf=2, cut_point=k, cut_point_sha256=digest, leader_node_id=2, leader_term=9,
                t_observed_ms=TS, unfrozen_at_ms=TS + 15, completed_at_ms=TS + 300,
                freeze_ms=17, check_passed=True, expected_tablets_sha256="7" * 64, nodes=nodes)


def manifest(raw, *, bad_proof=False):
    # inventory_online hashes everything up to, but excluding, the digest footer.
    rows = [{"format": "hourwing-online-v2"},
            {"file": "cluster.json", "size": 2, "sha256": sha(b"{}")},
            {"file": "cut-receipt.json", "size": len(raw), "sha256": sha(raw)}]
    nodes = json.loads(raw)["nodes"]
    rows.extend({"dir": f'node-{node["node_id"]}'} for node in nodes)
    rows.append({"dir": "proofs"})
    for node in nodes:
        rows.append({"file": f'proofs/node-{node["node_id"]}.json', "size": 1000,
                     "sha256": "0" * 64 if bad_proof else node["complete_sha256"]})
    body = b"".join(encode(dict(sorted(row.items()))) + b"\n" for row in rows)
    return body + encode({"sha256": sha(body)}) + b"\n", sha(body)


def retention():
    nodes = [dict(node_id=i, reachable=True, healthy=True, retention_period_ms=None,
                  peer_addr="private-address") for i in (1, 2, 3)]
    return audit.retention_evidence({"status": "success",
                                     "data": {"cluster": "private-cluster", "nodes": nodes}})


def marker(family):
    return {"type": "gauge", "help": "drill " + family, "unit": "seconds"}


def metadata(data):
    return encode({"status": "success", "data": data})


def point(write, i=0):
    return {"metric": {"s": str(i), "__name__": write["family"]},
            "values": [write["values"][i]], "timestamps": [write["timestamp_ms"]]}


class AuditTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.posts = []
        client = audit.CutLedger([RED, BLUE])

        def post(path, raw):
            self.posts.append((path, raw))
            return 204, b""

        def source(path):
            family = parse_qs(urlsplit(path).query)["metric"][0]
            return 200, metadata({family: [marker(family)]})

        def run_cut(cut_id):
            # A writer can finish inside the caller's cut bracket. Its batch
            # includes two independently observable points and one metadata update.
            client.write(RED, TS, [4.5, 5.5], post, metadata_get=source)
            self.receipt = receipt(cut_id)
            return receipt_bytes(self.receipt)

        ticks = iter([1, 2, 3, 4, 5, 10, 11, 12, 13, 20, 21, 22, 23])
        with patch.object(audit, "time") as clock:
            clock.monotonic_ns.side_effect = ticks
            client.write(RED, TS + 999, [1.25, 2.5], post, metadata_get=source)
            client.write(BLUE, TS + 999, [3.5], post)
            client.cut(run_cut)
            client.write(RED, TS - 999, [6.5], post, metadata_get=source)
        self.ledger = json.loads(client.seal(retention()))
        self.before, self.blue, self.during, self.after = self.ledger["writes"]
        self.rows = {RED: [point(self.before), point(self.before, 1), point(self.during, 1)],
                     BLUE: [point(self.blue)]}
        first = self.before["family"]
        self.meta = {RED: {first: [marker(first)]}, BLUE: {}}
        self.policy = retention()
        self.overrides = {}

    def get(self, path):
        parsed = urlsplit(path)
        route = parsed.path.split("/")[2]
        kind = parsed.path.split("/")[-1]
        if (route, kind) in self.overrides:
            return self.overrides[route, kind]
        if kind == "metadata":
            self.assertFalse(parsed.query)
            return 200, metadata(self.meta[route])
        self.assertEqual(kind, "export")
        prefix = "hw_cut_" + self.ledger["client"] + "_"
        self.assertEqual(parse_qs(parsed.query), {"match[]": ['{__name__=~"' + prefix + '.*"}']})
        return 200, b"".join(encode(row) + b"\n" for row in self.rows[route])

    def prepare(self):
        ledger = encode(self.ledger)
        raw = receipt_bytes(self.receipt)
        inventory, digest = manifest(raw)
        (self.root / "ledger.json").write_bytes(ledger)
        (self.root / "cut.json").write_bytes(raw)
        (self.root / "manifest.jsonl").write_bytes(inventory)
        for name, body in audit.readback_files(ledger, raw, digest, self.policy, self.get):
            (self.root / name).write_bytes(body)
        return ["--ledger", str(self.root / "ledger.json"),
                "--receipt", str(self.root / "cut.json"), "--receipt-sha256", sha(raw),
                "--manifest", str(self.root / "manifest.jsonl"), "--bundle-sha256", digest,
                "--restored", str(self.root)]

    def check(self, code, args=None):
        if args is None:
            args = self.prepare()
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err), \
                patch("socket.create_connection", side_effect=AssertionError("network")), \
                patch("subprocess.Popen", side_effect=AssertionError("subprocess")):
            actual = audit.main(args)
        self.assertEqual(err.getvalue(), "")
        output = out.getvalue()
        for secret in ("private-", "hw_cut_", self.ledger["client"], str(self.root)):
            self.assertNotIn(secret, output)
        report = json.loads(output)
        self.assertEqual(actual, code, report)
        self.assertEqual(report["verdict"], ("covered", "violation", "incomplete")[code])
        return report

    def test_real_wire_markers_and_per_point_overlap(self):
        path, compressed = self.posts[0]
        self.assertEqual(path, f"/r/{RED}/api/v1/write")
        name = self.before["family"].encode()
        raw = b""
        for i, value in enumerate([1.25, 2.5]):
            labels = field(1, field(1, b"__name__") + field(2, name))
            labels += field(1, field(1, b"s") + field(2, str(i).encode()))
            raw += field(1, labels + field(2, b"\x09" + struct.pack("<d", value)
                                          + b"\x10" + varint(TS + 999)))
        raw += field(3, b"\x08\x02" + field(2, name) + field(4, b"drill " + name)
                     + field(5, b"seconds"))
        self.assertEqual(compressed, snappy_literal(raw))
        report = self.check(0)
        self.assertEqual(report["requests"], {"acknowledged": 4})
        self.assertEqual(report["samples"], dict(required=3, required_present=3, overlap=2,
                                                 overlap_present=1, overlap_absent=1, forbidden=1))
        self.assertEqual(report["metadata"], dict(required=1, required_present=1, overlap=1,
                                                  overlap_absent=1, forbidden=1))

    def test_diagnostic_wall_times_and_list_order_never_decide_membership(self):
        self.receipt["t_observed_ms"] = TS + 90_000
        self.ledger["cut"]["receipt_sha256"] = sha(receipt_bytes(self.receipt))
        self.ledger["writes"].reverse()
        family = self.during["family"]
        self.meta[RED][family] = [marker(family)]
        for start, end in ((9, 10), (20, 21), (4, 25)):
            with self.subTest(start=start, end=end):
                self.during.update(start_ns=start, end_ns=end)
                self.during["metadata"]["observed_ns"] = end + 1
                self.assertEqual(self.check(0)["metadata"]["overlap_present"], 1)
        self.rows[RED].pop()
        self.assertEqual(self.check(0)["samples"]["overlap_absent"], 2)

    def test_confirmed_loss_wrong_value_and_leak_even_with_wrong_tenant(self):
        self.rows[RED].pop(0)
        self.rows[RED][0]["values"][0] = 2.6
        self.rows[BLUE].append(point(self.after))
        self.rows[BLUE].append(point(self.before, 1))
        errors = self.check(1)["violations"]
        self.assertEqual(errors, dict(missing_acknowledged_samples=1, wrong_samples=1,
                                      cross_tenant_samples=2, post_cut_samples=1))

    def test_wrong_overlap_nan_and_duplicates_across_and_within_rows(self):
        self.rows[RED][-1]["values"][0] = None  # Product export of NaN.
        self.rows[RED].append(point(self.before))
        row = self.rows[BLUE][0]
        row["timestamps"] *= 2
        row["values"] *= 2
        self.assertEqual(self.check(1)["violations"], dict(duplicate_samples=2, wrong_samples=1))

    def test_label_and_millisecond_identity_are_exact(self):
        self.rows[BLUE][0]["metric"]["extra"] = "private-unexpected"
        self.rows[RED][0]["timestamps"][0] += 1
        self.assertEqual(self.check(1)["violations"],
                         dict(missing_acknowledged_samples=2, unexpected_samples=2))

    def test_metadata_is_compared_by_family_type_help_and_unit_per_route(self):
        family = self.before["family"]
        self.meta[RED].clear()
        self.meta[BLUE][family] = [marker(family)]
        leaked = self.after["family"]
        self.meta[RED][leaked] = [marker(leaked)]
        self.assertEqual(self.check(1)["violations"],
                         dict(missing_acknowledged_metadata=1, cross_tenant_metadata=1,
                              post_cut_metadata=1))
        self.meta[BLUE].clear()
        for field_name in ("type", "help", "unit"):
            with self.subTest(field=field_name):
                self.meta[RED] = {family: [marker(family), dict(marker(family), **{field_name: "x"})]}
                self.assertEqual(self.check(1)["violations"],
                                 dict(duplicate_metadata=1, wrong_metadata=1))


    def test_timeout_and_rejection_not_promoted_to_acknowledged_loss(self):
        self.rows[BLUE].clear()
        for status, label in (("timeout", "timeout"), ("transport", "transport"), (503, "non_204")):
            with self.subTest(status=status):
                self.blue["status"] = status
                report = self.check(2)
                self.assertEqual(report["requests"], {"acknowledged": 3, label: 1})
                self.assertEqual(report["samples"]["unconfirmed"], 1)
                self.assertFalse(report["violations"])
        self.after["status"] = "timeout"
        self.rows[RED].append(point(self.after))
        report = self.check(1)
        self.assertEqual(report["violations"]["post_cut_samples"], 1)
        self.assertEqual(report["gaps"]["write_timeout"], 1)

    def test_expired_or_unproven_ttl_does_not_prove_loss(self):
        policy = self.ledger["retention"]
        policy["nodes"][1]["retention_period_ms"] = 60_000
        policy["max_now_ms"] = TS + 2000
        self.check(0)
        self.rows[BLUE].clear()
        self.policy["nodes"][0]["retention_period_ms"] = 60_000
        for upper in (TS + 60_999, None, True):
            with self.subTest(upper=upper):
                self.policy["max_now_ms"] = upper
                result = self.check(2)
                self.assertIn("retention_uncertain_samples", result["gaps"])
                self.assertFalse(result["violations"])
        self.policy = retention()
        policy["nodes"].pop()
        self.assertIn("retention_policy", self.check(2)["gaps"])
        self.rows[RED].append(point(self.after))
        self.assertEqual(self.check(1)["violations"], {"post_cut_samples": 1})

    def test_204_is_not_proof_of_source_metadata_admission(self):
        self.meta[RED].clear()
        good = self.before["metadata"]
        for changed in (dict(body=metadata({}).decode()), dict(observed_ns=10),
                        dict(status="timeout"), dict(path="/api/v1/metadata"), dict(body=None)):
            with self.subTest(change=changed):
                self.before["metadata"] = dict(good, **changed)
                result = self.check(2)
                self.assertIn("no_comparable_required_metadata", result["gaps"])
                self.assertFalse(result["violations"])
        self.meta[RED][self.before["family"]] = [dict(marker(self.before["family"]), help="other")]
        self.before["metadata"] = dict(good, body=metadata({}).decode())
        self.assertFalse(self.check(2)["violations"])

    def test_response_errors_truncated_jsonl_duplicate_keys_and_invalid_dimensions(self):
        valid = encode(self.rows[RED][0])
        for response in ((200, valid), (200, valid + b"\n\n"),
                         (200, b'{"metric":{},"metric":{}}\n'),
                         (200, encode(dict(self.rows[RED][0], values=[])) + b"\n"),
                         (200, encode(dict(self.rows[RED][0], timestamps=[True])) + b"\n"),
                         (200, encode(dict(self.rows[RED][0], values=[True])) + b"\n"),
                         (200, b"NaN\n"), (503, b"private-error")):
            with self.subTest(response=response):
                self.overrides[RED, "export"] = response
                self.assertEqual(self.check(2)["gaps"], {"invalid_or_missing_samples_read": 1})
        self.overrides.clear()
        for raw in (b"", b'{"status":"error","data":{}}',
                    b'{"status":"success","data":{},"warnings":["private-partial"]}',
                    b'{"status":"success","data":{"m":[],"m":[]}}'):
            self.overrides[RED, "metadata"] = (200, raw)
            self.assertEqual(self.check(2)["gaps"], {"invalid_or_missing_metadata_read": 1})

    def test_restored_scope_and_complete_body_required_even_for_empty_reads(self):
        for filename in ("export-0.jsonl", "metadata-1.json", "readback.json"):
            args = self.prepare()
            (self.root / filename).unlink()
            self.check(2, args)
        args = self.prepare()
        # Even truncation on a line boundary is detectable against the inventory.
        (self.root / "export-0.jsonl").write_bytes(encode(self.rows[RED][0]) + b"\n")
        self.assertFalse(self.check(2, args)["violations"])
        for change in ("missing", "windowed", "timeout", "tenant", "limited"):
            with self.subTest(change=change):
                args = self.prepare()
                path = self.root / "readback.json"
                inventory = json.loads(path.read_bytes())
                scopes = inventory["scopes"]
                if change == "missing":
                    del scopes[BLUE]
                elif change == "windowed":
                    scopes[RED]["export"]["path"] += "&end=1"
                elif change == "timeout":
                    scopes[RED]["export"]["status"] = "timeout"
                elif change == "tenant":
                    scopes[RED]["export"]["path"] = scopes[BLUE]["export"]["path"]
                else:
                    scopes[BLUE]["metadata"]["path"] += "?limit=1"
                path.write_bytes(encode(inventory))
                result = self.check(2, args)
                self.assertFalse(result["violations"])
                if change == "timeout":
                    self.assertEqual(result["gaps"]["restore_timeout_samples"], 1)

    def test_rejects_damaged_receipt_even_when_outer_digests_recomputed(self):
        for mutation in ("v1", "proof", "generation", "K", "term", "identity", "node"):
            with self.subTest(mutation=mutation):
                self.receipt = receipt(self.ledger["cut"]["cut_id"])
                if mutation == "v1":
                    self.receipt["format"] = "hourwing-online-v1"
                elif mutation == "proof":
                    self.receipt["check_passed"] = False
                elif mutation == "generation":
                    self.receipt["nodes"][1]["generation"] = 0
                elif mutation == "K":
                    self.receipt["cut_point"]["catalog_version"] += 1
                elif mutation == "term":
                    self.receipt["leader_term"] += 1
                elif mutation == "identity":
                    self.receipt["cluster_identity_sha256"] = "0" * 64
                else:
                    self.receipt["nodes"][0]["cut_point_sha256"] = "0" * 64
                self.ledger["cut"]["receipt_sha256"] = sha(receipt_bytes(self.receipt))
                self.assertEqual(self.check(2)["gaps"], {"invalid_or_missing_receipt": 1})

    def test_independent_digests_exact_bytes_and_restored_bundle_binding(self):
        for name in ("--receipt-sha256", "--bundle-sha256"):
            args = self.prepare()
            args[args.index(name) + 1] = "0" * 64
            self.check(2, args)
        for name in ("manifest.jsonl", "cut.json", "ledger.json"):
            args = self.prepare()
            with (self.root / name).open("ab") as handle:
                handle.write(b"\n")
            self.check(2, args)
        args = self.prepare()
        other, digest = manifest(receipt_bytes(receipt("other")))
        (self.root / "manifest.jsonl").write_bytes(other)
        args[args.index("--bundle-sha256") + 1] = digest
        self.assertEqual(self.check(2, args)["gaps"], {"invalid_or_missing_bundle_manifest": 1})
        other, digest = manifest(receipt_bytes(self.receipt), bad_proof=True)
        (self.root / "manifest.jsonl").write_bytes(other)
        args[args.index("--bundle-sha256") + 1] = digest
        self.assertEqual(self.check(2, args)["gaps"], {"invalid_or_missing_bundle_manifest": 1})
        for key in ("receipt_sha256", "ledger_sha256", "bundle_sha256"):
            args = self.prepare()
            path = self.root / "readback.json"
            inventory = json.loads(path.read_bytes())
            inventory[key] = "0" * 64
            path.write_bytes(encode(inventory))
            self.assertIn("invalid_or_missing_readback_inventory", self.check(2, args)["gaps"])

    def test_no_cross_process_clocks_pending_cut_duplicate_attempts_or_partial_ledger(self):
        saved = copy.deepcopy(self.ledger)
        for section, changes in (
            ("ledger", dict(clock="unix_ms")), ("ledger", dict(sealed_count=3)),
            ("cut", dict(client="0" * 32)), ("cut", dict(state="pending")),
            ("cut", dict(start_ns=20)), ("cut", dict(complete_ns=False)),
            ("cut", dict(attempt="b" * 32)), ("cut", dict(receipt_sha256="0" * 64)),
            ("write", dict(client="b" * 32)), ("write", dict(start_ns=99)),
            ("write", dict(status=204.0)), ("write", dict(route="unknown")),
            ("write", dict(family=self.during["family"])), ("write", dict(values=[False])),
        ):
            with self.subTest(section=section, changes=changes):
                self.ledger = copy.deepcopy(saved)
                target = {"ledger": self.ledger, "cut": self.ledger["cut"],
                          "write": self.ledger["writes"][0]}[section]
                target.update(changes)
                self.assertIn("invalid_or_missing_ledger", self.check(2)["gaps"])

    def test_missing_overlap_or_post_cut_control_is_incomplete(self):
        self.during.update(start_ns=5, end_ns=7)
        self.during["metadata"]["observed_ns"] = 8
        self.rows[RED].append(point(self.during))
        self.meta[RED][self.during["family"]] = [marker(self.during["family"])]
        self.assertIn("no_comparable_overlap_samples", self.check(2)["gaps"])
        self.after.update(start_ns=15)
        self.assertIn("no_comparable_forbidden_samples", self.check(2)["gaps"])

    def test_collector_fails_closed_on_bad_routes_fork_or_incomplete_call(self):
        for routes in ([RED], [RED, RED], [RED, "default"], [RED, "a:*"], [RED, "a/b"]):
            with self.assertRaises(ValueError):
                audit.CutLedger(routes)
        client = audit.CutLedger([RED, BLUE])
        with patch.object(audit.os, "getpid", return_value=-1):
            with self.assertRaises(ValueError):
                client.cut(lambda name: self.fail("forked cut"))
        client.cut(lambda name: receipt_bytes(receipt(name)))

        def timeout(*_):
            raise TimeoutError("private-transport-error")

        self.assertEqual(client.write(RED, TS, [1], timeout), "timeout")

        def broken(*_):
            with self.assertRaises(ValueError):
                client.seal(retention())
            raise RuntimeError("cancelled")

        with self.assertRaises(RuntimeError):
            client.write(RED, TS, [1], broken)
        with self.assertRaises(ValueError):
            client.seal(retention())
        with self.assertRaises(ValueError):
            client.cut(lambda name: self.fail("second cut"))


if __name__ == "__main__":
    unittest.main()
