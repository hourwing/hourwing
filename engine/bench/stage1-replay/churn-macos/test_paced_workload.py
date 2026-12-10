import gzip
import hashlib
import json
from pathlib import Path
import struct
import tempfile
import unittest

import paced_workload as workload
import pilot


class PacedInputTests(unittest.TestCase):
    def test_only_the_planned_slots_change_identity(self):
        shape = workload.Shape(slots=37, period=3, measured=6, churn=3)
        modes = workload.input_plan(shape)
        stable, churn = modes["stable"], modes["churn"]
        self.assertEqual(stable["logical_sha256"], churn["logical_sha256"])
        self.assertEqual(stable["frames"][:shape.period], churn["frames"][:shape.period])
        last_generation = [0] * shape.slots
        visits = [0] * shape.slots
        for tick in range(shape.seconds):
            low, high = shape.interval(tick)
            changed = 0
            for slot in range(low, high):
                generation = shape.generation(slot, tick, True)
                changed += generation != last_generation[slot]
                last_generation[slot] = generation
                visits[slot] += 1
            self.assertEqual(changed, shape.churn if tick >= shape.period else 0)
            self.assertEqual(stable["frames"][tick]["bytes"], churn["frames"][tick]["bytes"])
        self.assertEqual(visits, [3] * shape.slots)

    def test_reopen_audit_detects_values_duplicates_and_missing_points(self):
        # Nine reports from the same slot also exercise more than one byte of seen bits.
        shape = workload.Shape(slots=1, period=1, measured=8, churn=1)
        [(low, high, selector)] = workload.shards(shape)
        rows = [{"metric": pilot.labels(0, tick), "timestamps": [workload.ts(tick)],
                 "values": [struct.unpack("<d", workload.bits(0, tick))[0]]} for tick in range(shape.seconds)]
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp)

            def check(records):
                body = b"".join(json.dumps(row).encode() + b"\n" for row in records)
                (path / "00.ndjson.gz").write_bytes(gzip.compress(body))
                index = [{"shard": 0, "low": low, "high": high, "selector": selector, "status": 200,
                          "file": "00.ndjson.gz", "start_ns": 1, "end_ns": 2, "body_bytes": len(body),
                          "body_sha256": hashlib.sha256(body).hexdigest()}]
                result = workload.audit_exports(path, index, shape, True)
                return tuple(result[key] for key in ("observed", "missing", "duplicate", "extra", "wrong_bits"))

            self.assertEqual(check(rows), (9, 0, 0, 0, 0))
            self.assertEqual(check([*rows[1:], rows[-1]]), (9, 1, 1, 0, 0))
            self.assertEqual(check([*rows[:-1], rows[-1] | {"values": [0.5]}]), (9, 0, 0, 0, 1))
            self.assertEqual(check([*rows[:-1], rows[-1] | {"metric": pilot.labels(0, 0)}]), (9, 1, 0, 1, 0))


if __name__ == "__main__":
    unittest.main()
