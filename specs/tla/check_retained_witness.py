"""Offline P0-A TLC checks. Run serially and keep each trace in a fresh temp directory."""

import argparse
import json
import re
import subprocess
import tempfile
from dataclasses import asdict, dataclass
from pathlib import Path

from run_tlc import SPEC_DIR, resolve_java_bin


FOCUSED = "PacificARetainedRecovery"
# Permanent-loss checkpoints under the shipped bounds, by former replica role.
# A first promotion consumes a lease tick that a secondary replacement saves.
BOUNDS = {
    "PacificACpLeaseRead": ((), ()),
    "PacificADataPlaneIdem": ((5,), (5,)),
    "PacificAMigrationRepair": ((5,), (5, 8, 11)),
    FOCUSED: ((5, 8, 11), (5, 8, 11)),
}


@dataclass(frozen=True)
class Case:
    bounds: str
    role: str
    fault: str
    probe: int
    expected: str
    mode: str = "normal"

    @property
    def label(self):
        return f"{self.bounds}-{self.role}-{self.fault}-{self.probe}-{self.mode}"


def generation_cases():
    for mode, expected in (
        ("same-label", "exhausted"),
        ("generation-lww-witness", "NoGenerationCompaction"),
        ("generation-history", "exhausted"),
        ("generation-history-witness", "NoGenerationCompaction"),
        ("id-conflict", "Inv4_GlobalSeriesIdUniqueness"),
        ("drop-history", "Inv5_ReadCompletenessFailClosed"),
        ("wrong-winner", "Inv5_ReadCompletenessFailClosed"),
    ):
        yield Case("PacificAMultiGeneration", "Secondary", "Crash", 0, expected, mode)


def cases(legacy_only):
    for role_index, role in enumerate(("Primary", "Secondary")):
        for fault in ("Crash", "DiskLost"):
            # Same clock/fault bounds, but choose only the original idle-node
            # pairing action. Probe 10 proves that copying before promotion works.
            for probe in (10, 11):
                yield Case(FOCUSED, role, fault, probe,
                           "NoWitness" if probe == 10 else "exhausted", "legacy")
            if legacy_only:
                continue
            for bounds, disk_probes in BOUNDS.items():
                for probe in ((4, 5, 8, 11) if fault == "Crash" else (5, 8, 11)):
                    reachable = (probe in disk_probes[role_index] if fault == "DiskLost"
                                 else probe == 4 or bounds == FOCUSED)
                    yield Case(bounds, role, fault, probe, "NoWitness" if reachable else "exhausted")
            # No reachability tripwire: exhaust BOTH legal orderings and all clock interleavings.
            yield Case(FOCUSED, role, fault, 0, "exhausted")
            yield Case(FOCUSED, role, fault, 0, "WitnessOnlineAck", "skip-copy")
            yield Case(FOCUSED, role, fault, 0, "WitnessDualPrefixAtSwitch", "drop-snapshot")
    if not legacy_only:
        yield Case(FOCUSED, "Secondary", "Crash", 0, "NoPartialCopy", "partial")
        yield Case(FOCUSED, "Secondary", "Crash", 0, "exhausted", "full-next")
        yield from generation_cases()


def config_for(case):
    cfg = (SPEC_DIR / f"{case.bounds}.cfg").read_text()
    cfg = re.sub(r"^SPECIFICATION \w+$", "SPECIFICATION WitnessSpec", cfg, flags=re.M)
    cfg = re.sub(r"^    (OldRole|SecondFault|Probe|LegacyPairingOnly) = .*\n", "", cfg, flags=re.M)
    constants, invariants = cfg.split("\nINVARIANTS\n")
    constants += (f'\n    OldRole = "{case.role}"\n    SecondFault = "{case.fault}"'
                  f'\n    Probe = {case.probe}\n    LegacyPairingOnly = '
                  + ("TRUE" if case.mode == "legacy" else "FALSE"))
    if case.mode == "skip-copy":
        constants += "\n    CompleteForRetainedReuse <- IgnoreCopyForMutation"
    if case.mode == "drop-snapshot":
        constants += "\n    PromotionSnapshot <- DropSnapshotForMutation"
    core = [v.strip() for v in invariants.splitlines()
            if v.strip() and v.strip() not in {"NoWitness", "WitnessOnlineAck", "WitnessDualPrefixAtSwitch", "WitnessSafety"}]
    if case.bounds == "PacificAMultiGeneration" or case.mode in {"full-next", "partial"}:
        # With one scope b1 overwrites b0 at t=1, b2 extends the same labels
        # at t=2, and b3 has different labels (the ID-rebinding mutation).
        if case.mode in {"generation-history", "generation-history-witness", "drop-history"}:
            constants = constants.replace('ClientBatches = {"b1"}', 'ClientBatches = {"b2"}')
        if case.mode == "id-conflict":
            constants = constants.replace('ClientBatches = {"b1"}', 'ClientBatches = {"b3"}')
        override = {
            "id-conflict": "FindSeriesId <- ReuseUnrelatedId",
            "drop-history": "CompactScopeEntries <- DropOlderIds",
            "wrong-winner": "LogicalWinner <- PreferOlderGeneration",
        }.get(case.mode)
        if override:
            constants += "\n    " + override
        spec = "FullSpec"
        if case.mode.endswith("-witness"):
            spec = "GenerationSpec"
        core = re.findall(r"^    (Inv\d+_\w+)$", (SPEC_DIR / "PacificAMultiGeneration.cfg").read_text(), re.M)
        if len(core) != 10:
            raise ValueError("Expected the ten named core invariants")
        if case.expected in {"NoPartialCopy", "NoGenerationCompaction"}:
            core.append(case.expected)
        return (constants.replace("SPECIFICATION WitnessSpec", f"SPECIFICATION {spec}")
                + "\nINVARIANTS\n    " + "\n    ".join(core) + "\nPROPERTIES\n    CopyPrecedesReassignment\n    RetainedGrantSurvivesSwitch\n")
    checks = ["WitnessOnlineAck", "WitnessDualPrefixAtSwitch", *core, "WitnessSafety"]
    if case.probe:
        checks.append("NoWitness")
    return constants + "\nINVARIANTS\n    " + "\n    ".join(checks) + "\n"


def run_case(case, cfg, java, jar, out):
    path = out / case.label
    path.mkdir()
    cfg_file = path / "witness.cfg"
    cfg_file.write_text(cfg)
    cmd = [
        java, "-Xmx384m", "-XX:+UseSerialGC", "-XX:-UsePerfData",
        f"-Duser.home={out / 'home'}", f"-Djava.io.tmpdir={path}",
        "-Dutil.ExecutionStatisticsCollector.id=NO_STATISTICS",
        "-cp", str(jar), "tlc2.TLC", "-workers", "1",
        "-noGenerateSpecTE", "-metadir", str(path / "states"),
        "-config", str(cfg_file), str(SPEC_DIR / "PacificARetainedWitness.tla"),
    ]
    log = path / "tlc.log"
    with log.open("w") as stream:
        result = subprocess.run(cmd, cwd=path, stdout=stream, stderr=subprocess.STDOUT,
                                timeout=180, env={"PATH": "/usr/bin:/bin", "LANG": "C"})
    output = log.read_text()
    errors = re.findall(r"^Error: Invariant (\w+) is violated\.", output, re.M)
    stats = re.search(r"([\d,]+) distinct states found, ([\d,]+) states left on queue", output)
    last_state = output.rsplit("\nState ", 1)[-1]
    trace_step = re.search(r"^/\\ step = (\d+)$", last_state, re.M)
    expected_step = {"skip-copy": 13, "drop-snapshot": 11}.get(case.mode)
    if case.expected == "NoWitness":
        expected_step = case.probe
    exhausted = (result.returncode == 0 and "No error has been found" in output
                 and stats and stats[2] == "0")
    failed_as_expected = (result.returncode == 12 and errors == [case.expected]
                          and (expected_step is None or (trace_step and int(trace_step[1]) == expected_step)))
    # Keep the bounds, schedule, mutation and trace interpretation next to the raw log.
    # A reached probe is an early stop; only a successful empty queue is exhaustion.
    result_kind = ("exhausted" if exhausted else
                   "reachability" if failed_as_expected and case.expected.startswith("No") else
                   "mutation" if failed_as_expected else "unexpected")
    receipt = {
        **asdict(case), "result": result_kind, "exit_code": result.returncode,
        "specification": re.search(r"^SPECIFICATION (\w+)", cfg, re.M)[1],
        "actual_invariants_violated": errors,
        "terminal_trace_step": int(trace_step[1]) if trace_step else None,
        "distinct_states": int(stats[1].replace(",", "")) if stats else None,
        "queue_left": int(stats[2].replace(",", "")) if stats else None,
        "bounds_and_checks": cfg_file.name, "trace": log.name,
        "snapshot_scope": "at promotion, before background repair, for the returning retained disk's authorized history",
        "idle_disk_scope": "new idle secondary starts Backfilling without historical coverage",
    }
    (path / "receipt.json").write_text(json.dumps(receipt, indent=2) + "\n")
    if not (exhausted if case.expected == "exhausted" else failed_as_expected):
        raise SystemExit(f"{case.label}: expected {case.expected}, got {errors or result.returncode}. See {log}")
    print(case.label, case.expected, f"distinct={stats[1]}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prepare-only", action="store_true", help="generate configs without running TLC")
    parser.add_argument("--legacy-only", action="store_true", help="check the original promotion action")
    parser.add_argument("--same-label", action="store_true",
                        help="run just the default multi-generation safety, witness and mutation cases")
    args = parser.parse_args()
    jar = SPEC_DIR.parents[1] / ".cache" / "tla2tools.jar"
    if not jar.is_file():
        raise SystemExit("Missing local TLC jar")
    java = resolve_java_bin()
    if not args.prepare_only:
        out = Path(tempfile.mkdtemp(prefix="hourwing-retained-"))
        print(f"Receipts: {out}", flush=True)
        settings = out / "home" / ".tlaplus"
        settings.mkdir(parents=True)
        (settings / "esc.txt").write_text("NO_STATISTICS\n")
    suite = list(cases(args.legacy_only))
    if args.same_label:
        suite = list(generation_cases())
    for case in suite:
        cfg = config_for(case)
        if not args.prepare_only:
            run_case(case, cfg, java, jar, out)
    print(f"{len(suite)} cases {'prepared' if args.prepare_only else 'checked'}.")


if __name__ == "__main__":
    main()
