#!/usr/bin/env python3
"""Short, synthetic filesystem fixtures for the P1 evidence sealer."""
import argparse
import contextlib
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

import seal_g6_shards as sealer
from summarize_g6 import combine


TOOLS = Path(__file__).resolve().parent
TMP_ROOT = None
TEST = "g6_three_node_seeded_fault_matrix"
BINARY = hashlib.sha256(b"synthetic release").hexdigest()


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def dump(path, data):
    path.write_text(json.dumps(data, sort_keys=True, indent=1) + "\n", encoding="utf-8")


def load(path):
    return json.loads(path.read_bytes())


def snapshot(directory):
    return {
        f.relative_to(directory).as_posix(): (digest(f), f.stat().st_mtime_ns)
        for f in directory.rglob("*") if f.is_file()
    }


def log_text(failed=False):
    name = "FAILED" if failed else "ok"
    return (
        f"running 1 test\ntest {TEST} ... {name}\n"
        f"test result: {name}. {int(not failed)} passed; {int(failed)} failed; "
        "0 ignored; 0 measured; 9 filtered out; finished in 0.01s\n"
    )


class Fixture:
    def __init__(self, directory, start, count, steps, operation):
        directory.mkdir()
        self.directory = directory
        self.plan = dict(commit="a"*40, binary_sha256=BINARY, profile="v2",
                         start=start, seeds=2*count, steps=steps, shard_size=2)
        self.plan_file = directory / "plan.json"
        dump(self.plan_file, self.plan)
        self.triples = []
        for i in range(count):
            seed = start + 2*i
            stem = f"seeds-{seed}-{seed+1}"
            raw, log, result = (directory / (stem+suffix) for suffix in (".json", ".log", ".result.json"))
            selected = 2*steps
            dump(raw, dict(gate="M1-G6", criterion="G6-3", profile="v2", seed_start=seed, seeds=2,
                           steps_per_seed=steps, ops={operation:selected, "stale_router_write":1},
                           effective_ops={operation:selected-2}, noop_ops={operation:1},
                           rejected_ops={operation:1, "stale_router_write":1}, acked_samples=2, attempted_samples=3,
                           max_disk_bytes=(100 if steps==2 else 300)*(i+1), max_disk_inodes=50-i,
                           invariant_violations=0, harness_errors=0, failures=[], passed=True))
            log.write_bytes(log_text().encode())
            rec = dict(exit=0, exact_test_passed=True, log_sha256=digest(log), receipt_sha256=digest(raw))
            if i >= 2:
                rec.update(binary_sha256_before=BINARY, binary_sha256_after=BINARY)
            dump(result, rec)
            self.triples.append((raw,log,result))
        self.summary = directory / "summary.json"
        self.sums = directory / "SHA256SUMS"
        self.rebuild_summary()
        prefix = [self.plan_file, *self.triples[0], *self.triples[1]]
        checks = {f.name:digest(f) for f in prefix}
        prefix_bytes = json.dumps(checks, sort_keys=True, separators=(",", ":")).encode()
        self.pin = dict(shards=count, plan_sha256=digest(self.plan_file),
                        first_two_sha256=hashlib.sha256(prefix_bytes).hexdigest())

    def rebuild_sums(self):
        ordered = [self.plan_file, self.summary, *(t[0] for t in self.triples), *(t[2] for t in self.triples)]
        self.sums.write_text("".join(f"{digest(f)}  {f.name}\n" for f in ordered))

    def rebuild_summary(self):
        rows = [t[0] for t in self.triples]
        p = self.plan
        dump(self.summary, combine(rows, "v2", p["start"], p["seeds"], p["steps"]))
        self.rebuild_sums()


class SealTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(dir=TMP_ROOT)
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.short = Fixture(self.root/"first input", 100, 4, 2, "write")
        self.long = Fixture(self.root/"second input", 500, 3, 3, "strong_read")
        self.output = self.root/"delivery"/"sealed"
        installed = self.root/"installed tools"
        installed.mkdir()
        for name in ("seal_g6_shards.py", "run_g6_shards.py", "summarize_g6.py"):
            shutil.copyfile(TOOLS/name, installed/name)
        # This installation has its own two tiny plans and a previously recorded legacy prefix.
        self.ref = installed/"g6_scale_seal_pins.json"
        dump(self.ref, {"short":self.short.pin, "long":self.long.pin})
        self.cli = installed/"seal_g6_shards.py"

    def invoke(self, args, code):
        proc = subprocess.run([sys.executable, "-B", str(self.cli), *map(str,args)], cwd=self.root,
                              env=dict(os.environ, PYTHONDONTWRITEBYTECODE="1"), capture_output=True, text=True)
        self.assertEqual(proc.returncode, code, (proc.stdout,proc.stderr))
        return proc.stdout if code == 0 else proc.stderr

    def seal(self, code=0, out=None):
        return self.invoke(["seal", "--short", self.short.directory, "--long", self.long.directory,
                            "--output", out or self.output], code)

    def verify(self, code=0, *extra):
        return self.invoke(["verify", "--evidence", self.output, *extra], code)

    def test_round_trip_bytes_report_determinism_and_offline_verify(self):
        before = [snapshot(f.directory) for f in (self.short,self.long)]
        receipt = self.seal()
        inventory = load_inventory(self.output/"SHA256SUMS")
        expected = {"REPORT.md"}
        for key, fixture in (("short",self.short),("long",self.long)):
            for f in fixture.directory.iterdir():
                rel = key+"/"+f.name
                expected.add(rel)
                self.assertEqual((self.output/rel).read_bytes(), f.read_bytes())
                self.assertEqual(inventory[rel], digest(f))
        self.assertEqual(set(inventory), expected)
        report = (self.output/"REPORT.md").read_text(encoding="utf-8")
        self.assertIn("| 短段 | 100–107 | 4 | 8 | 2 | 16 | 12 | 8 | 0 | 0 | 400 | 50 |", report)
        self.assertIn("| 长段 | 500–505 | 3 | 6 | 3 | 18 | 9 | 6 | 0 | 0 | 900 | 50 |", report)
        self.assertIn("| 写入 | write | 16 | 8（50.000%） | 4（25.000%） | 4（25.000%） |", report)
        self.assertIn("| 写入 | write | 0 | 0（—） | 0（—） | 0（—） |", report)
        self.assertIn("| 旧路由写入 | stale_router_write | 4 | 0（0.000%） | 0（0.000%） | 4（100.000%） |", report)
        self.assertIn(digest(self.short.summary), report)
        self.assertEqual(receipt, self.seal(out=self.root/"independent copy"))
        self.assertEqual(before, [snapshot(f.directory) for f in (self.short,self.long)])
        for fixture in (self.short,self.long):
            fixture.directory.rename(fixture.directory.with_suffix(".moved"))
        archived = snapshot(self.output)
        root_sha = digest(self.output/"SHA256SUMS")
        self.assertEqual(receipt,f"SHA256SUMS  sha256={root_sha}\n")
        self.assertEqual(self.verify(0, "--sha256", root_sha), receipt)
        self.assertEqual(snapshot(self.output),archived)

    def test_short_or_long_incomplete_and_source_final_files_missing(self):
        self.long.sums.unlink()
        self.assertIn("SHA256SUMS",self.seal(2))
        self.long.rebuild_sums()
        self.long.summary.unlink()
        self.assertIn("summary",self.seal(2))
        self.long.sums.unlink()
        for f in self.long.triples[-1]:
            f.unlink()
        self.assertIn("2/3",self.seal(2))
        self.short.summary.unlink()
        self.short.sums.unlink()
        for f in self.short.triples[-1]:
            f.unlink()
        message = self.seal(2)
        self.assertIn("3/4",message)
        self.assertIn("2/3",message)
        self.assertFalse(self.output.parent.exists())

    def test_terminal_red_or_zero_tests_never_publish(self):
        raw,log,result = self.long.triples[-1]
        log.write_text("running 0 tests\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 10 filtered out; finished in 0s\n")
        dump(result, {**load(result), "log_sha256":digest(log)})
        self.long.rebuild_sums()
        self.seal(2)
        log.write_text(log_text(failed=True))
        dump(raw, {**load(raw), "passed":False, "seeds":1, "invariant_violations":1,
                   "failures":[{"seed":504, "failure":"synthetic invariant"}]})
        dump(result, {**load(result), "exit":101, "exact_test_passed":False,
                      "receipt_sha256":digest(raw), "log_sha256":digest(log)})
        self.long.summary.unlink()
        self.long.sums.unlink()
        before = snapshot(self.long.directory)
        self.assertIn("504",self.seal(2))
        self.assertEqual(snapshot(self.long.directory), before)
        self.assertFalse(self.output.exists())

    def test_first_two_formats_and_original_seven_file_digest(self):
        raw,log,result = self.short.triples[1]
        original = result.read_bytes()
        dump(result, {**load(result), "binary_sha256_before":BINARY, "binary_sha256_after":BINARY})
        self.short.rebuild_sums()
        self.assertIn("旧片格式", self.seal(2))
        result.write_bytes(original)
        raw.write_bytes(raw.read_bytes()+b" ")
        dump(result, {**load(result), "receipt_sha256":digest(raw)})
        self.short.rebuild_summary()  # all ordinary hashes and counts now agree
        self.assertIn("七份原件", self.seal(2))
        self.assertFalse(self.output.exists())

    def test_each_new_shard_requires_two_equal_binary_hashes(self):
        path = self.short.triples[2][2]
        new = load(path)
        for omit, wrong in ((('before','after'),None),(('before',),None),(('after',),None),((), 'before'),((), 'after')):
            with self.subTest(omit=omit,wrong=wrong):
                fields = new.copy()
                for suffix in omit:
                    del fields["binary_sha256_"+suffix]
                if wrong:
                    fields["binary_sha256_"+wrong] = "9"*64
                dump(path, fields)
                self.short.rebuild_sums()
                self.seal(2)
                self.assertFalse(self.output.exists())

    def test_plan_summary_raw_log_and_producer_inventory(self):
        raw, log, _ = self.short.triples[-1]
        for path in (raw, log, self.short.sums, self.short.summary, self.short.plan_file):
            with self.subTest(file=path.name):
                original = path.read_bytes()
                if path == self.short.summary:
                    dump(path, {**load(path), "max_disk_bytes":999})
                    self.short.rebuild_sums()
                else:
                    path.write_bytes(original + b" ")
                self.seal(2)
                self.assertFalse(self.output.exists())
                path.write_bytes(original)
                self.short.rebuild_sums()

    def test_raw_schedule_and_outcomes_checked_with_matching_file_hashes(self):
        raw, _, result = self.short.triples[-1]
        original = raw.read_bytes()
        for fault, message in (("outcome", "unaccounted outcomes"), ("steps", "incomplete schedule"),
                               ("failed", "failed seed")):
            with self.subTest(fault=fault):
                row = json.loads(original)
                if fault == "failed":
                    row["passed"] = False
                else:
                    row["effective_ops"]["write"] -= 1
                    if fault == "steps":
                        row["ops"]["write"] -= 1
                dump(raw, row)
                dump(result, {**load(result), "receipt_sha256":digest(raw)})
                self.short.rebuild_sums()
                self.assertIn(message, self.seal(2))
                self.assertFalse(self.output.exists())

    def test_copy_error_and_source_change_leave_no_published_directory(self):
        copy = shutil.copyfile
        def interrupted(src, dst):
            copy(src, dst)
            raise OSError("synthetic copy interruption")
        def changed(src, dst):
            copy(src, dst)
            if Path(src) == self.long.triples[-1][1]:
                with Path(src).open("ab") as f:
                    f.write(b"\n")
        args = ["seal", "--short", str(self.short.directory), "--long", str(self.long.directory),
                "--output", str(self.output)]
        for fault in (interrupted, changed):
            with self.subTest(fault=fault.__name__), mock.patch.object(sealer,"PINS",self.ref), \
                    mock.patch.object(shutil,"copyfile",fault), contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(sealer.main(args),2)
                self.assertFalse(self.output.exists())
                self.assertEqual(list(self.output.parent.iterdir()),[])

    def test_root_index_report_and_detached_digest(self):
        self.seal()
        self.assertIn("外部记录",self.verify(2,"--sha256","0"*64))
        index = self.output/"SHA256SUMS"
        original = index.read_bytes()
        index.write_bytes(original+b"\n")
        self.assertIn("封存清单",self.verify(2))
        index.write_bytes(original)
        report = self.output/"REPORT.md"
        report.write_text(report.read_text().replace("400 | 50", "401 | 50"))
        inventory = load_inventory(index)
        inventory["REPORT.md"] = digest(report)
        index.write_text("".join(f"{h}  {n}\n" for n,h in sorted(inventory.items())))
        self.assertIn("中文报告",self.verify(2))

    def test_new_destination_and_disjoint_inputs(self):
        self.output.mkdir(parents=True)
        self.assertIn("已存在",self.seal(2))
        self.assertEqual(list(self.output.iterdir()),[])
        self.assertIn("重叠",self.seal(2,out=self.short.directory/"new"))
        self.assertFalse((self.short.directory/"new").exists())


def load_inventory(path):
    pairs = [line.split("  ",1) for line in path.read_text().splitlines()]
    return {name:value for value,name in pairs}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tmp-root", type=Path, help="parent of the disposable synthetic directories")
    TMP_ROOT = parser.parse_args().tmp_root
    unittest.main(argv=[sys.argv[0]], verbosity=2)
