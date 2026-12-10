import os
from pathlib import Path
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch

import audit
import matrix
import pilot


class CpuEvidenceTest(unittest.TestCase):
    def test_preflight_rejects_an_unknown_local_harness(self):
        for module in (pilot, audit):
            with self.subTest(module=module.__name__):
                original = matrix.file_hash
                with patch.object(matrix, "file_hash", side_effect=lambda p: "0" * 64
                                  if p == Path(module.__file__) else original(p)):
                    with self.assertRaisesRegex(RuntimeError, "fingerprint differs"):
                        matrix.accepted_inputs()

    def test_matrix_rejects_malformed_current_source_bindings(self):
        accepted = matrix.accepted_inputs()
        valid = {"cpu_evidence_schema": matrix.CPU_EVIDENCE_SCHEMA, **matrix.harness_pins(),
                 "accepted_inputs_sha256": matrix.file_hash(matrix.ACCEPTED)}
        self.assertEqual(matrix.recorded_pilot_sha256(valid, accepted), valid["pilot_sha256"])
        self.assertEqual(matrix.recorded_pilot_sha256({}, accepted), accepted["pilot_sha256"])
        with self.assertRaisesRegex(RuntimeError, "legacy audit_sha256 differs"):
            matrix.recorded_pilot_sha256({"audit_sha256": "0" * 64}, accepted)
        with TemporaryDirectory() as directory:
            root = Path(directory)
            for key, replacement, error in (
                ("audit_sha256", "0" * 64, "audit_sha256"),
                ("audit_sha256", None, "audit_sha256"),
                ("pilot_sha256", None, "pilot_sha256"),
                ("accepted_inputs_sha256", None, "accepted_inputs_sha256"),
                ("cpu_evidence_schema", None, "legacy pilot_sha256"),
                ("cpu_evidence_schema", 99, "unknown CPU evidence schema"),
            ):
                with self.subTest(key=key, replacement=replacement):
                    broken = dict(valid)
                    if replacement is None:
                        del broken[key]
                    else:
                        broken[key] = replacement
                    pilot.write(root / "plan.json", broken)
                    with self.assertRaisesRegex(RuntimeError, error):
                        matrix.verify(root)

    def test_current_audit_uses_the_recorded_timebase_and_raw_integer_delta(self):
        base = 2**63
        start = {"user": base, "system": base}
        end = {"user": base + 2_000, "system": base + 400}
        receipts = [{"db": {"cpu_ticks": start}}, {"db": {"cpu_ticks": end}}]
        for numer, denom, seconds in ((1, 1, 0.0000024), (125, 3, 0.0001)):
            with self.subTest(numer=numer, denom=denom):
                timebase = {"numer": numer, "denom": denom}
                plan = {"mach_timebase": timebase}
                run = {**plan, "server_cpu_ticks": {"start": start, "end": end},
                       "server_cpu_s_over_measured_window": seconds}
                with patch.object(pilot, "WARMUP", 1), patch.object(pilot, "mach_timebase", side_effect=AssertionError):
                    self.assertEqual(audit.cpu_evidence(run, plan, receipts, legacy=False),
                                     (seconds, {"status": "converted", "mach_timebase": timebase,
                                                "start_ticks": start, "end_ticks": end}))
                    with self.assertRaisesRegex(RuntimeError, "reported CPU seconds"):
                        audit.cpu_evidence({**run, "server_cpu_s_over_measured_window": 0}, plan, receipts, legacy=False)
                    with self.assertRaisesRegex(RuntimeError, "CPU timebase"):
                        audit.cpu_evidence(run, {"mach_timebase": {"numer": 1, "denom": 0}}, receipts, legacy=False)

    def test_legacy_audit_preserves_raw_value_without_a_host_timebase(self):
        with patch.object(pilot, "mach_timebase", side_effect=AssertionError):
            self.assertEqual(audit.cpu_evidence({"server_cpu_s_over_measured_window": 0.024}, {}, [], legacy=True),
                             (None, {"status": "unknown_timebase", "raw_value": 0.024,
                                     "raw_unit": "mach_absolute_ticks_divided_by_1e9"}))

    def test_summary_keeps_unknown_cpu_out_of_medians_and_pairs(self):
        cells = []
        for round_ in range(1, 4):
            for mode, seconds in (("stable", None if round_ == 2 else 0.5), ("churn", float(round_))):
                cells.append({**dict.fromkeys(matrix.KEYS, 1), "engine": "hourwing", "round": round_, "mode": mode,
                              "measured_server_cpu_s": seconds, "readback": {"live": 1, "reopen": 1}})
        groups, paired = matrix.summarize(cells)
        self.assertIsNone(groups["hourwing/stable"]["median"]["measured_server_cpu_s"])
        self.assertEqual(groups["hourwing/churn"]["median"]["measured_server_cpu_s"], 2.0)
        self.assertEqual(paired["hourwing"][0]["churn_minus_stable_pct"]["measured_server_cpu_s"], 100.0)
        self.assertNotIn("measured_server_cpu_s", paired["hourwing"][1]["churn_minus_stable_pct"])

    def test_real_self_rusage_matches_process_cpu_clock(self):
        timebase = pilot.mach_timebase()
        start = pilot.process_metrics(os.getpid())["cpu_ticks"]
        start_ns = time.process_time_ns()
        while time.process_time_ns() - start_ns < 75_000_000:
            pass
        time.sleep(0.01)
        end = pilot.process_metrics(os.getpid())["cpu_ticks"]
        expected = (time.process_time_ns() - start_ns) / 1e9
        self.assertAlmostEqual(pilot.cpu_seconds(start, end, timebase), expected, delta=0.005)


if __name__ == "__main__":
    unittest.main()
