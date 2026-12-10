"""Exercise the public progress property on committed source with one temporary edit at a time."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent
sys.dont_write_bytecode = True
sys.path.insert(0, str(HERE.parent))
import candidate
import history_runner as shared

TEST = "a_surviving_replicas_committed_prefix_is_monotone_and_bounded_by_its_disk"
SOURCE = "engine/crates/hourwing-tablet-contract/src/fence.rs"
TEST_PATH = "engine/crates/hourwing-tablet-contract/tests/progress_properties.rs"
ORIGINAL = """        if clamped > self.committed_seq {
            self.committed_seq = clamped;
        }
        self.committed_seq
    }
"""
CHANGES = {
    "regressed_report": ORIGINAL.replace("        self.committed_seq\n", "        clamped\n"),
    "missed_last_durable": ORIGINAL.replace("        if clamped >", "        if clamped < self.durable_seq && clamped >"),
}


def digest(data):
    return hashlib.sha256(data).hexdigest()


def run(opt):
    opt.output.mkdir(parents=True, exist_ok=False)
    print(opt.output / "receipt.json", flush=True)
    with tempfile.TemporaryDirectory(dir=candidate.temp_parent()) as tmp:
        root = Path(tmp)
        engine, ref = candidate.materialize(root, opt.repo or Path.cwd(), opt.ref, opt.source)
        receipt = {"commit": ref, "source_tree_sha256": candidate.fingerprint(engine),
                   "test": TEST, "cases": {}, "combinations": 490, "promotions": 245,
                   "test_sha256": digest((HERE / "progress_properties.rs").read_bytes())}

        def save():
            (opt.output / "receipt.json").write_text(json.dumps(receipt, indent=2) + "\n")

        test = root / TEST_PATH
        test.parent.mkdir(exist_ok=True)
        if test.exists() and test.read_bytes() != (HERE / "progress_properties.rs").read_bytes():
            raise ValueError("the selected revision contains a different property")
        receipt["fixture"] = "reused" if test.exists() else "added"
        if not test.exists():
            test.write_bytes((HERE / "progress_properties.rs").read_bytes())
        receipt["prepared_sha256"] = candidate.fingerprint(engine)
        source = root / SOURCE
        original = source.read_bytes()
        text = original.decode()
        if text.count(ORIGINAL) != 1:
            raise ValueError("progress transition has changed")
        receipt["source"] = SOURCE
        receipt["source_sha256"] = digest(original)
        command = ["test", "--locked", "--offline", "-j1", "-p", "hourwing-tablet-contract", "--test",
                   "progress_properties", TEST, "--", "--exact", "--test-threads=1"]
        if not opt.prepare:
            prefix, env = shared.offline_env(root, engine)
        receipt["command"] = command
        anchor = "    assert_eq!(\n        (observed, fence.committed_seq),"
        body = test.read_text()
        shared.require(body.count(anchor) == 1, "missing progress observation")
        panic_line = body.count("\n", 0, body.index(anchor)) + 1
        receipt["expected_panic"] = [TEST_PATH.removeprefix("engine/"), panic_line]

        def observe(name, red):
            if opt.prepare:
                return {"outcome": "prepared"}
            proc = subprocess.run(prefix + command, cwd=root / "engine", env=env,
                                  stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
            output = proc.stdout.decode(errors="replace")
            (opt.output / (name + ".log")).write_bytes(proc.stdout)
            want = "FAILED" if red else "ok"
            case = dict(test=TEST, test_file=receipt["expected_panic"][0], reason=["role=", "previous=", "request="])
            verdict = shared.assess(proc.returncode, output, [case], panic_line if red else None)
            shared.require(verdict == ("预期红" if red else "通过"), name + ": " + verdict)
            detail = None
            if red:
                match = re.search(r"assertion `left == right` failed: (role=.*)\n\s*left: (.*)\n\s*right: (.*)", output)
                if not match:
                    raise ValueError(name + ": other assertion")
                detail = dict(zip(("input", "actual", "expected"), match.groups()))
            return {"outcome": want, "exit": proc.returncode, "sha256": digest(proc.stdout), "witness": detail}
        receipt["baseline"] = observe("clean", False)
        save()
        for name, variant in CHANGES.items():
            changed = text.replace(ORIGINAL, variant).encode()
            if changed == original:
                raise ValueError(name + ": empty mutation")
            source.write_bytes(changed)
            try:
                row = {"source_sha256": digest(changed), "negative": observe(name, True)}
            finally:
                source.write_bytes(original)
            shared.require(source.read_bytes() == original, "progress transition restore mismatch")
            row["restored"] = observe(name + "-restored", False)
            receipt["cases"][name] = row
            save()
        shared.require(candidate.fingerprint(engine) == receipt["prepared_sha256"], "restored engine differs")
        receipt["status"] = "prepared" if opt.prepare else "complete"
        save()
    print(receipt["status"], sorted(receipt["cases"]))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    inputs = p.add_mutually_exclusive_group()
    inputs.add_argument("--repo", type=Path)
    inputs.add_argument("--source", type=Path)
    p.add_argument("--ref")
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--prepare", action="store_true")
    args = p.parse_args()
    shared.require(not (args.ref and args.source), "--source and --ref select different inputs")
    args.output = args.output.resolve()
    run(args)
