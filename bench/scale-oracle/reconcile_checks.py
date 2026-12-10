"""Offline driver controls. The synthetic HTTP responses are never DB evidence."""
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import reconcile as driver


class ReconciliationControls(unittest.TestCase):
    def test_remote_write_encodes_signed_zero_and_multibyte_timestamp(self):
        sample = {"labels": {"__name__": "m"}, "timestamp_ms": 150, "value_bits": "8000000000000000"}
        # One literal Snappy block, one Label and one Sample; hand-derived wire bytes.
        wire = bytes.fromhex("1f 78 0a 1d 0a 0d 0a 08 5f5f6e616d655f5f 12 01 6d "
                             "12 0c 09 0000000000000080 10 96 01")
        self.assertEqual(driver.remote_write([sample]), wire)

    def test_invalid_target_or_changed_fixture_fails_before_network(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            frozen = root / "frozen"
            frozen.mkdir()
            (frozen / "manifest.json").write_bytes((driver.ROOT / "frozen/manifest.json").read_bytes())
            (frozen / "stable.ndjson").write_bytes(b"changed\n")
            cases = [("http://127.0.0.1:19201", root), ("http://192.0.2.1:9201", driver.ROOT),
                     ("http://localhost:9201", driver.ROOT), ("http://127.0.0.1:9201/path", driver.ROOT)]
            for url, fixture in cases:
                with self.subTest(url=url), patch.object(driver, "request", side_effect=AssertionError("unexpected HTTP")):
                    with self.assertRaises(ValueError):
                        driver.run("stable", url, root / "out", fixture)
                    self.assertFalse((root / "out").exists())

    def test_unknown_or_rejected_write_stops_before_export(self):
        for accepted, failure in [(0, (302, b"")), (1, TimeoutError("lost reply"))]:
            with self.subTest(accepted=accepted), tempfile.TemporaryDirectory() as temp:
                out = Path(temp) / "evidence"
                responses = [(200, b"")] + [(204, b"")] * accepted + [failure]
                with patch.object(driver, "request", side_effect=responses):
                    with self.assertRaises(driver.RunFailure) as caught:
                        driver.run("stable", "http://127.0.0.1:19201", out)
                self.assertEqual(caught.exception.code, 3)
                ledger = [json.loads(row) for row in (out / "ack.ndjson").read_bytes().splitlines()]
                self.assertEqual(sum(r["samples"] for r in ledger if r["event"] == "acked"), 8 * accepted)
                self.assertEqual(sum(r["event"] == "prepared" for r in ledger), accepted + 1)
                self.assertFalse((out / "export.json").exists())

    def test_replayed_ack_cannot_replace_another_batch(self):
        with tempfile.TemporaryDirectory() as temp:
            _, batches, _ = driver.make_plan("churn", driver.ROOT)
            receipts = [driver.event(b, kind) for b in batches for kind in ("prepared", "acked")]
            receipts[-1] = receipts[1]
            ledger = Path(temp) / "ack.ndjson"
            ledger.write_bytes(b"".join(map(driver.line, receipts)))
            with self.assertRaises(driver.RunFailure) as caught:
                driver.verify_acks(ledger, batches)
            self.assertEqual(caught.exception.code, 3)

    def test_export_gate_after_full_acks(self):
        raw = (driver.ROOT / "examples/churn-observed.raw.ndjson").read_bytes()
        for response, code in [((200, raw), 0), ((200, b""), 1), ((200, b"null\n"), 4), ((503, raw), 4)]:
            with self.subTest(code=code, size=len(response[1])), tempfile.TemporaryDirectory() as temp:
                out = Path(temp) / "evidence"
                responses = [(200, b"")] + [(204, b"")] * 36 + [response]
                with patch.object(driver, "request", side_effect=responses) as http:
                    if code:
                        with self.assertRaises(driver.RunFailure) as caught:
                            driver.run("churn", "http://127.0.0.1:19201", out)
                        self.assertEqual(caught.exception.code, code)
                    else:
                        driver.run("churn", "http://127.0.0.1:19201", out)
                        calls = [call.args for call in http.call_args_list]
                        self.assertEqual([(args[1], args[2]) for args in calls],
                                         [("GET", driver.EXPORT)] + [("POST", driver.WRITE)] * 36 + [("GET", driver.EXPORT)])
                        plan = json.loads((out / "plan.json").read_bytes())["batches"]
                        sent = [args[3] for args in calls[1:-1]]
                        self.assertEqual([driver.digest(b) for b in sent], [b["sha256"] for b in plan])
                        self.assertEqual(b"".join(sent), (out / "requests.snappy").read_bytes())
                self.assertEqual((out / "export.body").read_bytes(), response[1])
                if code in (0, 1):
                    result = json.loads((out / "result.json").read_bytes())
                    self.assertEqual(result["acked_samples"], 288)
                    self.assertEqual(result["missing"], 288 if code else 0)

    def test_full_label_timestamp_bits_and_duplicate_affect_verdict(self):
        base = {"labels": {"__name__": "m", "revision": "r1"}, "timestamp_ms": 99,
                "value_bits": "8000000000000000"}
        for change in [{"labels": {"__name__": "m", "revision": "r0"}}, {"timestamp_ms": 100}]:
            delta = driver.compare([base], [{**base, **change}])
            self.assertEqual((delta["missing"], delta["extra"]), (1, 1))
        delta = driver.compare([base], [{**base, "value_bits": "0000000000000000"}, base])
        self.assertEqual((delta["wrong_bits"], delta["duplicates"]), (1, 1))


if __name__ == "__main__":
    unittest.main()
