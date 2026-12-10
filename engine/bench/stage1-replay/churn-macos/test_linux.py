import json
import lzma
import math
import os
from pathlib import Path
import sys
import tarfile
from tempfile import TemporaryDirectory
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import linux
import linux_stats
import matrix
import pilot

ORIGINALS = os.environ.get("HOURWING_LINUX_CHURN_RAW")
CELL_FILES = ("plan.json", "result.json", "writes.ndjson", "input-sha256.tsv",
              "listener.json", "reopen-listener.json", "live.ndjson.xz", "reopen.ndjson.xz")


class LinuxChurnTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.inputs, cls.pins = linux.fixtures()

    def test_frozen_36_frame_prefix_and_mac_source_pair(self):
        self.assertEqual([self.pins[k]["distinct_identities"] for k in ("stable", "churn")], [12000, 36000])
        self.assertEqual([self.pins[k]["points"] for k in ("stable", "churn")], [36000, 36000])
        for mode in self.inputs:
            self.assertEqual(len(self.inputs[mode][0]), 36)
        accepted = matrix.accepted_inputs()
        historical = {**matrix.PREVIOUS_HARNESS_SHA256, "cpu_evidence_schema": matrix.CPU_EVIDENCE_SCHEMA,
                      "accepted_inputs_sha256": matrix.file_hash(matrix.ACCEPTED)}
        self.assertEqual(matrix.recorded_pilot_sha256(historical, accepted), historical["pilot_sha256"])
        historical["audit_sha256"] = matrix.harness_pins()["audit_sha256"]
        with self.assertRaisesRegex(RuntimeError, "audit_sha256"):
            matrix.recorded_pilot_sha256(historical, accepted)

    def test_mutated_frame_or_wrong_elf_is_rejected(self):
        frames, points = self.inputs["stable"]
        changed = bytearray(frames[0])
        changed[-1] ^= 1
        with patch.object(pilot, "fixture", return_value=([bytes(changed), *frames[1:]], points)):
            with self.assertRaisesRegex(RuntimeError, "input differs"):
                linux.fixtures()
        with TemporaryDirectory() as tmp:
            file = Path(tmp) / "unaccepted-executable"
            file.write_bytes(b"\x7fELF")
            file.chmod(0o700)
            with self.assertRaisesRegex(RuntimeError, "ELF fingerprint differs"):
                linux.binary_paths(SimpleNamespace(hourwing=file, vm=file))

    def test_linux_proc_counter_fields(self):
        fields = ["0"] * 22
        fields[0], fields[11], fields[12], fields[19], fields[21] = "S", "231", "12", "999", "4096"
        stat = "41 (exe with ) in name) " + " ".join(fields)
        self.assertEqual(linux_stats.stat_fields(stat, 41),
                         {"cpu_ticks": {"user": 231, "system": 12}, "process_start_ticks": 999, "rss_pages": 4096})
        with self.assertRaisesRegex(ValueError, "unexpected Linux stat PID"):
            linux_stats.stat_fields(stat, 42)

    @unittest.skipUnless(sys.platform == "linux", "requires real Linux /proc")
    def test_real_proc_ticks_match_linux_process_clock(self):
        t = linux_stats.timebase()
        sample = lambda: linux_stats.process_metrics(os.getpid(), t)
        start = sample()
        clock = time.process_time()
        while time.process_time() - clock < 0.08:
            pass
        end = sample()
        elapsed = time.process_time() - clock
        self.assertEqual(start["process_start_ticks"], end["process_start_ticks"])
        self.assertEqual(end["rss_bytes"], end["rss_pages"] * t["page_size_bytes"])
        self.assertAlmostEqual(linux_stats.cpu_seconds(start["cpu_ticks"], end["cpu_ticks"], t), elapsed,
                               delta=2 / t["clock_ticks_per_second"])

    def materialize(self, step, arm, target):
        with tarfile.open(Path(ORIGINALS) / f"{step}.tar.gz", "r:gz") as archive:
            found = [member.name for member in archive.getmembers()
                     if member.name.endswith(f"/{arm}/churn-cell/plan.json")]
            self.assertEqual(len(found), 1)
            prefix = found[0].removesuffix("plan.json")
            for name in CELL_FILES:
                member = archive.getmember(prefix + name)
                self.assertTrue(member.isfile() or name.endswith(".xz") and member.islnk() and
                                member.linkname.startswith(prefix))
                with archive.extractfile(member) as stream:
                    (target / name).write_bytes(stream.read())

    @unittest.skipUnless(ORIGINALS, "set HOURWING_LINUX_CHURN_RAW to archived private trial directory")
    def test_all_original_linux_cells(self):
        checked = 0
        for round_, order in enumerate(linux.ORDER, 1):
            for cell in order:
                engine, mode = cell.split("/")
                with self.subTest(round=round_, engine=engine, mode=mode), TemporaryDirectory() as tmp:
                    path = Path(tmp)
                    self.materialize(f"{mode}-{round_}", "A" if engine == "hourwing" else "B", path)
                    row = linux.verify_cell(path, engine, mode, self.inputs)
                    self.assertEqual(row["harness_sha256"], linux.LEGACY_PILOT)
                    self.assertEqual((row["requests_204"], row["ack_total_points"], row["readback"]["reopen"]),
                                     (36, 36000, 36000))
                    checked += row["readback"]["reopen"]
        self.assertEqual(checked, 432000)

    @unittest.skipUnless(ORIGINALS, "set HOURWING_LINUX_CHURN_RAW to archived private trial directory")
    def test_archived_cell_corruption_is_rejected(self):
        for mutation, error in (("bit", "extra or incorrect points"), ("missing", "data missing after clean reopen"),
                                ("timebase", "reported CPU seconds differ"),
                                ("pid", "process identity differ"), ("source", "unrecognized Linux pilot source")):
            with self.subTest(mutation=mutation), TemporaryDirectory() as tmp:
                path = Path(tmp)
                self.materialize("stable-1", "A", path)
                if mutation == "timebase":
                    for name in ("plan.json", "result.json"):
                        item = json.loads((path / name).read_text())
                        item["linux_timebase"]["clock_ticks_per_second"] *= 2
                        pilot.write(path / name, item)
                elif mutation == "pid":
                    trace = path / "writes.ndjson"
                    rows = [json.loads(line) for line in trace.read_text().splitlines()]
                    rows[0]["db"]["process_start_ticks"] += 1
                    trace.write_text("".join(json.dumps(row) + "\n" for row in rows))
                elif mutation == "source":
                    item = json.loads((path / "plan.json").read_text())
                    pilot.write(path / "plan.json", item | {"harness_sha256": "0" * 64})
                else:
                    export = path / "reopen.ndjson.xz"
                    first, _, rest = lzma.decompress(export.read_bytes()).partition(b"\n")
                    item = json.loads(first)
                    if mutation == "bit":
                        item["values"][0] = math.nextafter(item["values"][0], math.inf)
                    else:
                        item["values"].pop(0)
                        item["timestamps"].pop(0)
                    body = json.dumps(item).encode() + b"\n" + rest
                    export.write_bytes(lzma.compress(body))
                    run = json.loads((path / "result.json").read_text())
                    run["reopened_readback"]["body_sha256"] = pilot.sha(body)
                    pilot.write(path / "result.json", run)
                with self.assertRaisesRegex((RuntimeError, ValueError), error):
                    linux.verify_cell(path, "hourwing", "stable", self.inputs)


if __name__ == "__main__":
    unittest.main()
