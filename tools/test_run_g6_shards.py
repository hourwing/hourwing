#!/usr/bin/env python3
"""Exercise the shipped CLI with a private local Git fixture and two small Python executables."""
import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

import summarize_g6


CLI = Path(__file__).with_name("run_g6_shards.py").resolve()
TEST = "g6_three_node_seeded_fault_matrix"
TMP_ROOT = None


BUILDER = '''#!/usr/bin/env python3
import json,os,shutil,sys
from pathlib import Path
env=os.environ
assert sys.argv[1]=="test" and all(x in sys.argv for x in ("--release","--locked","--frozen","--offline","--no-run"))
assert sys.argv[sys.argv.index("--test")+1]=="g6_seed_matrix" and env["CARGO_NET_OFFLINE"]=="true"
assert Path.cwd().name=="engine"
with Path(env["FIX_BUILD_TRACE"]).open("a") as trace:
    print("build", file=trace)
dst=Path(env["CARGO_TARGET_DIR"])/"release/deps/g6_seed_matrix-fixture"
dst.parent.mkdir(parents=True)
shutil.copy2(env["FIX_PROGRAM"],dst)
if env.get("FIX_BUILD_MODE") == "dirty":
    Path("during-build").write_text("changed")
print(json.dumps(dict(reason="compiler-artifact",target=dict(name="g6_seed_matrix",kind=["test"]),
                      profile=dict(test=True),executable=str(dst))))
'''

PROGRAM = '''#!/usr/bin/env python3
import json,os,sys
from pathlib import Path
env=os.environ
test="g6_three_node_seeded_fault_matrix"
assert sys.argv[1]==test and "--exact" in sys.argv and "--nocapture" in sys.argv
start,n,steps=(int(env["HOURWING_G6_"+key]) for key in ("SEED_START","SEEDS","STEPS"))
assert env["HOURWING_G6_PROFILE"]=="v2" and env["HOURWING_G6_STOP_ON_FAILURE"]=="1"
with Path(env["FIX_EXEC_TRACE"]).open("a") as trace:
    print(start, n, steps, file=trace)
failed=int(env.get("FIX_FAIL_AT","-1"))
red=start<=failed<start+n
used=failed-start+1 if red else n
mode=env.get("FIX_MODE","green")
row=dict(gate="M1-G6",criterion="G6-3",profile="v2",seed_start=start,seeds=used,steps_per_seed=steps,
         ops={"write":used*steps},effective_ops={"write":used*steps},noop_ops={},rejected_ops={},
         acked_samples=used,attempted_samples=used,max_disk_bytes=17,max_disk_inodes=3,
         invariant_violations=int(red),harness_errors=0,passed=not red,
         failures=[{"seed":failed+(mode=="wrong-red"),"failure":"synthetic invariant"}] if red else [])
p=Path(env["HOURWING_G6_RECEIPT"])
if mode != "no-receipt":
    p.write_bytes((json.dumps(row, indent=1) + "\\n").encode())
if mode=="zero":
    print("running 0 tests\\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 11 filtered out; finished in 0s")
    sys.exit(0)
name="another_test" if mode=="wrong-name" else test
print("running 1 test")
if red:
    print(f"test {name} ... seed {failed}: synthetic invariant\\nthread '{name}' panicked at fixture.rs:1:1:\\nFAILED")
    print("test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 10 filtered out; finished in 0s")
    sys.exit(101)
if mode == "split":
    print(f"test {name} ... fixture output\\nok")
else:
    print(f"test {name} ... ok")
print("test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 10 filtered out; finished in 0s")
if mode=="binary-drift":
    with Path(__file__).open("a") as f:
        f.write("# synthetic binary drift\\n")
'''


def hash_bytes(data):
    return hashlib.sha256(data).hexdigest()


def file_hash(p):
    return hash_bytes(p.read_bytes())


def snapshot(p):
    return {f.relative_to(p).as_posix():(file_hash(f),f.stat().st_mtime_ns)
            for f in p.rglob("*") if f.is_file()}


def dump(p, obj):
    p.write_text(json.dumps(obj,sort_keys=True,indent=2)+"\n")


def load(p):
    return json.loads(p.read_bytes())


class CliTests(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory(dir=TMP_ROOT)
        self.addCleanup(work.cleanup)
        self.tmp = Path(work.name).resolve()
        self.repo = self.tmp/"unrelated directory"/"renamed checkout"
        self.engine = self.repo/"engine"
        self.engine.mkdir(parents=True)
        (self.engine/"Cargo.toml").write_text("# synthetic workspace\n")
        self.build = self.tmp/"local builder"
        self.build.write_text(BUILDER)
        self.build.chmod(0o755)
        self.program = self.tmp/"local test program"
        self.program.write_text(PROGRAM)
        self.program.chmod(0o755)
        self.bins = self.tmp/"cache"/"matrix"
        self.out = self.tmp/"evidence"
        self.build_trace = self.tmp/"build-count"
        self.trace = self.tmp/"launches"
        self.env = dict(os.environ, GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM="1",
                        GIT_AUTHOR_NAME="Fixture", GIT_COMMITTER_NAME="Fixture",
                        GIT_AUTHOR_EMAIL="test@invalid", GIT_COMMITTER_EMAIL="test@invalid",
                        FIX_BUILD_TRACE=str(self.build_trace), FIX_EXEC_TRACE=str(self.trace),
                        FIX_PROGRAM=str(self.program), PYTHONDONTWRITEBYTECODE="1", TMPDIR=str(self.tmp))
        self.git("init","--quiet")
        self.git("add", "--", "engine")
        self.commit()
        self.revision = self.git("rev-parse","HEAD")
        self.plan_args = ["--ref",self.revision,"--start","10","--seeds","5","--steps","3","--shard-size","2"]
        # Install today's tools next to one another after selecting the historical engine.
        tool_dir = self.repo / "tools"
        tool_dir.mkdir()
        self.installed = tool_dir / CLI.name
        shutil.copyfile(CLI, self.installed)
        shutil.copyfile(summarize_g6.__file__, tool_dir / "summarize_g6.py")

    def git(self,*args):
        return subprocess.check_output(["git","-c","core.hooksPath=/dev/null","-C",str(self.repo),*args],
                                       env=self.env,stderr=subprocess.DEVNULL,text=True).strip()

    def commit(self):
        self.git("commit","--no-gpg-sign","--quiet","-m","local test fixture")

    def invoke(self,*args,code=0,env=None,out=None,installed=False):
        base = [sys.executable,"-B",str(self.installed if installed else CLI)]
        if not installed:
            base.extend(["--repo",str(self.engine)])
        cmd = [*base,"--cargo",str(self.build),"--bin-dir",str(self.bins),"--output",str(out or self.out),*map(str,args)]
        p = subprocess.run(cmd,cwd=self.tmp,env={**self.env,**(env or {})},capture_output=True,text=True)
        self.assertEqual(p.returncode,code,(p.stdout,p.stderr))
        return p.stdout+p.stderr

    def starts(self):
        return [int(s.split()[0]) for s in self.trace.read_text().splitlines()] if self.trace.exists() else []

    def test_relocated_clean_build_yield_resume_and_read_only_completion(self):
        self.assertEqual(self.git("ls-tree", "--name-only", self.revision, "--", "tools"), "")
        self.invoke(*self.plan_args,"--max-new-shards","1",installed=True,code=3)
        plan = self.out/"plan.json"
        first = snapshot(self.out)
        self.assertEqual(self.starts(),[10])
        prefix = self.invoke("--plan", plan, "--verify-only", installed=True, code=3)
        self.assertEqual(prefix, "Verified prefix [10, 12); next seed 12.\n")
        (self.engine/"unrelated-local-edit").write_text("cached binary must be reused")
        self.invoke("--plan",plan,env={"FIX_MODE":"split"})
        self.assertEqual(self.starts(),[10,12,14])
        self.assertEqual(self.build_trace.read_text(),"build\n")
        self.assertEqual(load(self.out/"summary.json")["acked_samples"],5)
        for name,metadata in first.items():
            self.assertEqual(snapshot(self.out)[name],metadata)
        complete=snapshot(self.out)
        self.invoke("--plan",plan,"--verify-only")
        self.invoke("--plan",plan)
        self.assertEqual(snapshot(self.out),complete)
        self.assertEqual(self.starts(),[10,12,14])

    def test_first_build_requires_clean_engine_before_and_after(self):
        f = self.engine / "untracked"
        f.write_text("fixture")
        self.invoke(*self.plan_args,code=2)
        self.git("add","engine/untracked")
        self.invoke(*self.plan_args,code=2)
        self.assertFalse(self.build_trace.exists())
        self.git("restore", "--staged", "engine/untracked")
        f.unlink()
        self.assertIn("clean engine",self.invoke(*self.plan_args,code=2,env={"FIX_BUILD_MODE":"dirty"}))
        self.assertFalse((self.bins/"build.json").exists())
        self.assertFalse((self.out/"plan.json").exists())
        self.assertFalse(self.trace.exists())

    def test_different_commit_same_engine_and_partial_binary_cache(self):
        self.invoke(*self.plan_args,"--max-new-shards","1",code=3)
        (self.repo / "note").write_text("new commit, same engine")
        self.git("add", "note")
        self.commit()
        self.invoke("--plan",self.out/"plan.json","--max-new-shards","1",code=3)
        self.invoke("--plan",self.out/"plan.json","--ref","HEAD",code=2)
        new_args=["--ref","HEAD",*self.plan_args[2:]]
        self.invoke(*new_args,out=self.tmp/"other",code=2)
        new_bins=self.tmp/"empty-cache"
        self.invoke(*self.plan_args,"--bin-dir",new_bins,out=self.tmp/"cannot-first-build-old",code=2)
        (self.bins/"build.json").unlink()
        self.invoke("--plan",self.out/"plan.json",code=2)
        self.assertEqual(self.starts(),[10,12])
        self.assertEqual(self.build_trace.read_text(),"build\n")

    def test_first_red_preserves_executed_prefix_and_stops_all_resumes(self):
        self.invoke(*self.plan_args,env={"FIX_FAIL_AT":"12"},code=1)
        report=load(self.out/"first-red.json")
        self.assertEqual(report["seed"],12)
        raw=self.out/report["receipt"]
        self.assertEqual((load(raw)["seeds"],file_hash(raw)),(1,report["receipt_sha256"]))
        self.assertFalse((self.out/"summary.json").exists())
        original=snapshot(self.out)
        for args in ((),("--verify-only",)):
            self.invoke("--plan",self.out/"plan.json",*args,code=1)
        self.invoke("--resume-from",self.out,out=self.tmp/"separate",code=1)
        self.assertEqual(snapshot(self.out),original)
        (self.out/"first-red.json").unlink()  # older scratch producer has no marker
        self.invoke("--plan",self.out/"plan.json","--verify-only",code=1)
        self.assertFalse((self.out/"first-red.json").exists())
        self.assertEqual(self.starts(),[10,12])

    def test_interrupted_log_can_fork_without_repeating_verified_prefix(self):
        self.invoke(*self.plan_args,"--max-new-shards","1",code=3)
        orphan = self.out / "seeds-12-13.log"
        orphan.write_bytes(b"running 1 test\n")
        before=snapshot(self.out)
        self.invoke("--plan",self.out/"plan.json",code=2)
        fork=self.tmp/"new output"
        self.invoke("--resume-from",self.out,out=fork)
        self.assertEqual(snapshot(self.out),before)
        self.assertEqual(self.starts(),[10,12,14])
        for f in self.out.glob("seeds-10-11.*"):
            self.assertEqual(f.read_bytes(),(fork/f.name).read_bytes())
        self.assertEqual(load(fork/"summary.json")["seeds"],5)

    def test_partial_red_or_gap_cannot_be_copied_over(self):
        self.invoke(*self.plan_args,"--max-new-shards","1",code=3)
        green=load(self.out/"seeds-10-11.json")
        red={**green,"seed_start":12,"seeds":1,"passed":False,"invariant_violations":1,
             "failures":[{"seed":12,"failure":"synthetic invariant"}]}
        for i,(name,content) in enumerate((
            ("seeds-12-13.json",json.dumps(red)), ("seeds-12-13.json","{"),
            ("seeds-12-13.log","thread 'x' panicked at fixture.rs:1:1:\n"),
            ("seeds-12-13.log","fatal runtime error: interrupted synthetic test\n"),
            ("seeds-12-13.log","running 0 tests\n"), ("seeds-12-13.result.json.partial","{"),
            ("seeds-14-14.log","running 1 test\n"), ("seeds-12-13.result.json","{}"),
        )):
            with self.subTest(name=name,case=i):
                f = self.out / name
                f.write_text(content)
                before=snapshot(self.out)
                self.invoke("--resume-from",self.out,out=self.tmp/f"fork-{i}",code=2)
                self.assertEqual(snapshot(self.out),before)
                f.unlink()
        self.assertEqual(self.starts(),[10])

    def test_unpublished_green_result_is_retained_and_rerun_in_fork(self):
        self.invoke(*self.plan_args,"--max-new-shards","2",code=3)
        final=self.out/"seeds-12-13.result.json"
        final.rename(final.with_suffix(".json.partial"))
        before=snapshot(self.out)
        self.invoke("--plan",self.out/"plan.json",code=2)
        self.invoke("--resume-from",self.out,out=self.tmp/"fork")
        self.assertEqual(snapshot(self.out),before)
        self.assertEqual(self.starts(),[10,12,12,14])

    def test_busy_evidence_directory_refuses_read_or_resume(self):
        self.invoke(*self.plan_args,"--max-new-shards","1",code=3)
        fd=os.open(self.out,os.O_RDONLY)
        try:
            fcntl.flock(fd,fcntl.LOCK_EX)
            self.assertIn("directory in use",self.invoke("--plan",self.out/"plan.json","--verify-only",code=2))
            self.assertIn("directory in use",self.invoke("--plan",self.out/"plan.json",code=2))
        finally:
            os.close(fd)
        self.assertEqual(self.starts(),[10])

    def test_both_scale_intervals_with_constant_cost_python_receipts(self):
        for start,seeds,steps,size,pieces in ((5300000,21000,20,500,42),(7400000,2000,200,50,40)):
            with self.subTest(start=start):
                out=self.tmp/f"synthetic-{start}"
                self.invoke("--ref",self.revision,"--start",start,"--seeds",seeds,"--steps",steps,"--shard-size",size,out=out)
                self.invoke("--plan",out/"plan.json","--verify-only",out=out)
                summary=load(out/"summary.json")
                self.assertEqual([r["seed_start"] for r in summary["receipts"]],list(range(start,start+seeds,size)))
                self.assertEqual(len(summary["receipts"]),pieces)
                self.assertEqual(summary["operations"]["write"]["selected"],seeds*steps)

    def test_missing_final_metadata_is_only_published_by_run_after_validation(self):
        self.invoke(*self.plan_args)
        sums = self.out / "SHA256SUMS"
        saved = sums.read_bytes()
        sums.unlink()
        self.invoke("--plan",self.out/"plan.json","--verify-only",code=2)
        self.assertFalse(sums.exists())
        self.invoke("--plan",self.out/"plan.json")
        self.assertEqual(sums.read_bytes(),saved)
        self.assertEqual(self.starts(),[10,12,14])

    def test_binary_drift_during_run_remains_invalid_after_binary_is_restored(self):
        self.invoke(*self.plan_args,env={"FIX_MODE":"binary-drift"},code=2)
        result=load(self.out/"seeds-10-11.result.json")
        self.assertNotEqual(result["binary_sha256_before"],result["binary_sha256_after"])
        shutil.copy2(self.program,self.bins/"g6_seed_matrix")
        self.assertIn("binary SHA-256 changed",self.invoke("--plan",self.out/"plan.json",code=2))
        self.assertEqual(self.starts(),[10])

    def test_corrupt_binary_plan_result_log_receipt_summary_and_hashes(self):
        self.invoke(*self.plan_args)
        plan=self.out/"plan.json"
        for p in (self.bins/"g6_seed_matrix",self.out/"seeds-10-11.json",self.out/"seeds-10-11.log",
                  self.out/"SHA256SUMS",self.out/"seeds-12-13.result.json",self.out/"summary.json",
                  self.bins/"build.json",plan):
            with self.subTest(file=p.name):
                previous=p.read_bytes()
                if p.name == "summary.json":
                    dump(p, {**load(p), "acked_samples": 999})
                elif p.name.endswith(".result.json"):
                    dump(p, {**load(p), "receipt_sha256": "0" * 64})
                elif p.name in ("build.json", "plan.json"):
                    dump(p, {**load(p), "binary_sha256": "0" * 64})
                else:
                    p.write_bytes(previous + b" ")
                before=snapshot(self.out)
                self.invoke("--plan",plan,"--verify-only",code=2)
                self.assertEqual(snapshot(self.out),before)
                p.write_bytes(previous)
        self.invoke("--plan",plan,"--binary-sha256","1"*64,code=2)
        self.assertEqual(self.starts(),[10,12,14])

    def test_zero_wrong_name_missing_receipt_and_wrong_red_seed(self):
        for mode in ("zero","wrong-name","no-receipt","wrong-red"):
            with self.subTest(mode=mode):
                dest=self.tmp/("case-"+mode)
                env={"FIX_MODE":mode}
                if mode == "wrong-red":
                    env["FIX_FAIL_AT"] = "10"
                self.invoke(*self.plan_args,out=dest,env=env,code=2)
                self.assertFalse((dest/"first-red.json").exists())
                self.assertFalse((dest/"summary.json").exists())
                if mode=="zero":
                    result=dest/"seeds-10-11.result.json"
                    dump(result,{**load(result),"exact_test_passed":True})
                self.invoke("--plan",dest/"plan.json","--verify-only",out=dest,code=2)

    def test_legacy_flat_evidence_and_tree_keyed_release_cache(self):
        # Construct the prior plan/result/SHA256SUMS layout independently of the runner.
        tree=self.git("rev-parse",self.revision+":engine")
        self.bins=self.tmp/"bin"/tree
        self.bins.mkdir(parents=True)
        self.out.mkdir()
        binary = self.bins / "g6_seed_matrix"
        shutil.copy2(self.program, binary)
        cmd=["cargo","test","--release","--locked","-p","hourwing-cluster","--test","g6_seed_matrix","--no-run","--message-format=json"]
        dump(self.bins/"build.json",dict(commit=self.revision,engine_tree=tree,binary_sha256=file_hash(binary),cargo_command=cmd,rustc="fixture"))
        p=dict(commit=self.revision,binary_sha256=file_hash(binary),profile="v2",start=40,seeds=1,steps=2,shard_size=50)
        plan = self.out / "plan.json"
        dump(plan, p)
        raw = self.out / "seeds-40-40.json"
        log = self.out / "seeds-40-40.log"
        result = self.out / "seeds-40-40.result.json"
        raw.write_bytes(json.dumps(dict(gate="M1-G6",criterion="G6-3",profile="v2",seed_start=40,seeds=1,steps_per_seed=2,
            ops={"write":2},effective_ops={"write":2},noop_ops={},rejected_ops={},max_disk_bytes=3,max_disk_inodes=1,
            acked_samples=1,attempted_samples=1,invariant_violations=0,harness_errors=0,passed=True,failures=[]),indent=1).encode())
        log.write_text(f"running 1 test\ntest {TEST} has been running for over 60 seconds\ntest {TEST} ... ok\n"
                       "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 9 filtered out; finished in 1s\n")
        dump(result,dict(exit=0,exact_test_passed=True,log_sha256=file_hash(log),receipt_sha256=file_hash(raw)))
        summary = self.out / "summary.json"
        dump(summary, summarize_g6.combine([raw], "v2", 40, 1, 2))
        (self.out/"SHA256SUMS").write_text("".join(f"{file_hash(f)}  {f.name}\n" for f in (plan,summary,raw,result)))
        before=snapshot(self.out)
        self.invoke("--plan",plan,"--verify-only")
        self.assertEqual(snapshot(self.out),before)
        self.assertEqual(self.starts(),[])
        self.assertFalse(self.build_trace.exists())


if __name__ == "__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    # Keep earlier test invocations usable. Each test owns its repository and revision.
    parser.add_argument("--repo", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--ref", help=argparse.SUPPRESS)
    parser.add_argument("--tmp-root", type=Path, help="parent for disposable synthetic fixtures")
    TMP_ROOT = parser.parse_args().tmp_root
    suite=unittest.defaultTestLoader.loadTestsFromTestCase(CliTests)
    sys.exit(0 if unittest.TextTestRunner(verbosity=2).run(suite).wasSuccessful() else 1)
