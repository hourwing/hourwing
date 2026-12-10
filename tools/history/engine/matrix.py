#!/usr/bin/env python3
"""Run selected historical properties on a disposable offline copy. Default is text-only."""
import argparse
import csv
import difflib
import io
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
import uuid

HERE = Path(__file__).resolve().parent
sys.dont_write_bytecode = True
sys.path.insert(0, str(HERE.parent))
import candidate
import history_runner as shared

PATCH = HERE / "fixed-tests.patch"
EXPECTED = {
    *(f"D5 WAL spike {i}" for i in range(1, 6)), "W1", "W2", "W3", "W4", "W5 / R2-2",
    "W6", "W7", "R2-4", "C1 / SOL P0-5", *(f"S{i}" for i in range(1, 6)),
    *(f"H{i}" for i in (1, 2, 7, 8, 11, 12, 14)),
}


def load_cases():
    cases = json.loads((HERE / "cases.json").read_text())
    shared.require(len(cases) == len(EXPECTED) and {c["id"] for c in cases} == EXPECTED, "historical IDs differ")
    return cases


def index_text(cases):
    out = io.StringIO()
    writer = csv.writer(out, delimiter="\t", lineterminator="\n")
    writer.writerow(["历史编号", "提交", "类型", "可执行性质", "目标", "精确测试", "补充正控", "历史语义边界"])
    for c in cases:
        writer.writerow([c["id"], c["commit"], "双向" if c["mode"] == "double" else "仅正控",
                         c["property"], "/".join(shared.group(c)), c["test"],
                         ", ".join(c.get("also_positive", [])), c["boundary"]])
    return out.getvalue()


# Exact formatted functions from the integrated positive-only candidate. Keys identify
# the reviewed input hunk, so unrelated or future hunks cannot take this branch.
FORMATTED_TESTS = {
    "45af2cfa4ec6dcf2317a9fb2bc272e6096047a47b49e697452b0f8d2c40f4e64": {
        "short_group_write_is_terminal": "e149fda28f4f6d1f9496207da3b017fea5826fce577ffe98e7317c267a922b35"
    },
    "1554ce1a949f3a6c2a2e51526405ee791116f0e5f0638c73f158883d8101b414": {
        "contract_header_read_eio_is_fatal": "bfe06cfe369b57c604fb216a827d3c98fc5de8a5a57d9ecd4a89d12183d16989"
    },
    "8fed609937b01c6c3c484c8be6dbcede91a1d722d8a053b0f890c79c0a165088": {
        "p1_supported_samples_and_unsupported_exemplars_are_atomic": "d55800d564a0218550304ce2319476443118361b1545fdf71a41b77bc54d7c44",
        "p1_valid_rw2_series_is_counted_after_append": "ff5eff7aeb9865fe0ca145e6b1130e0d6275334f1faa1436c21a6250cd5f70be"
    }
}


def installed_hunk(data, path):
    expected = FORMATTED_TESTS.get(shared.sha(data))
    if not expected:
        return False
    text = path.read_text()
    for name, digest in expected.items():
        pattern = r"^(?:#\[test\]|#\[tokio::test\])\n(?:async )?fn " + re.escape(name) + r"\([^\n]*\{.*?^\}"
        definitions = re.findall(pattern, text, re.M | re.S)
        if len(definitions) != 1 or shared.sha(definitions[0].encode()) != digest:
            return False
    return True


def apply_tests(root, cases):
    # Select fixture files for this batch. A candidate may already contain the reviewed fixture.
    env = dict(os.environ, GIT_CEILING_DIRECTORIES=str(root.parent))
    files = {c["test_file"] for c in cases}
    for block in re.split(r"(?=^--- a/)", PATCH.read_text(), flags=re.M):
        if not block:
            continue
        name = block.splitlines()[0].removeprefix("--- a/")
        if name not in files:
            continue
        header, *hunks = re.split(r"(?=^@@ )", block, flags=re.M)
        for hunk in hunks:
            data = (header + hunk).encode()
            cmd = ["git", "apply", "--whitespace=error"]
            # Check reverse first: a pure insertion may also apply a second time.
            done = subprocess.run(cmd + ["--check", "--reverse", "-"], input=data, cwd=root,
                                  env=env, capture_output=True)
            if done.returncode and not installed_hunk(data, root / name):
                for fn in re.findall(r"^\+\s*(?:async )?fn (\w+)\(", hunk, re.M):
                    shared.require(not re.search(r"\bfn " + re.escape(fn) + r"\(", (root / name).read_text()),
                                   "conflicting existing test " + fn)
                subprocess.run(cmd + ["-"], input=data, cwd=root, env=env, check=True)


def control_diff(c, original):
    new = original.replace(c["before"], c["after"], 1)
    return "".join(difflib.unified_diff(original.splitlines(True), new.splitlines(True),
                                        "a/" + c["source"], "b/" + c["source"]))


def check_controls(cases, root):
    # Exercise the actual emitted patch and its undo on the selected candidate.
    env = dict(os.environ, GIT_CEILING_DIRECTORIES=str(root.parent))
    for c in cases:
        if c["mode"] != "double":
            continue
        path = root / c["source"]
        original = path.read_bytes()
        patch = control_diff(c, original.decode()).encode()
        cmd = ["git", "apply", "--whitespace=error"]
        subprocess.run(cmd + ["-"], input=patch, cwd=root, env=env, check=True)
        shared.require(path.read_bytes() == original.replace(c["before"].encode(), c["after"].encode(), 1), c["id"])
        subprocess.run(cmd + ["--reverse", "-"], input=patch, cwd=root, env=env, check=True)
        shared.require(path.read_bytes() == original, c["id"] + " reverse mismatch")


def anchor(case, root, changed=False):
    path = root / case["test_file"]
    src = path.read_text()
    if changed and case["test_file"] == case["source"]:
        src = src.replace(case["before"], case["after"], 1)
    name = re.escape(case["test"].split("::")[-1])
    start = re.search(r"^( *)#\[(?:tokio::)?test\]\n\1(?:async )?fn " + name + r"\(", src, re.M)
    shared.require(start, "missing test " + name)
    end = re.search("^" + start[1] + r"\}", src[start.end():], re.M)
    shared.require(end, "test body " + name)
    if case["mode"] == "positive":
        return
    body = src[start.start():start.end() + end.start()]
    key = case["anchor"]
    if key not in body:
        # rustfmt splits the chained call and the macro arguments across lines.
        key = {"W6": "assert!(\n        report\n            .failed",
               "H1": "assert_eq!(\n        status,\n        StatusCode::NO_CONTENT,"}.get(case["id"], key)
    shared.require(key and body.count(key) == 1, "ambiguous/missing test anchor " + case["id"])
    return src.count("\n", 0, start.start() + body.index(key)) + 1


def validate(cases, root):
    names = [(shared.group(c), name) for c in cases for name in [c["test"], *c.get("also_positive", [])]]
    shared.require(len(names) == len(set(names)), "duplicate exact test")
    for c in cases:
        for key in ("source", "test_file"):
            path = root / c[key]
            shared.require(path.resolve().is_relative_to(root) and path.is_file(), c["id"] + " " + key)
        shared.require(c["boundary"], c["id"])
        anchor(c, root)
        if c["mode"] == "double":
            data = (root / c["source"]).read_text()
            shared.require(c["before"] != c["after"] and data.count(c["before"]) == 1, c["id"] + " ambiguous change")
            shared.require(c["reason"] and all(c["reason"]), c["id"] + " panic reason")
            anchor(c, root, True)
        else:
            shared.require(c["mode"] == "positive" and not any(c[k] for k in ("before", "after", "anchor", "reason")), c["id"])
        for aux in c.get("also_positive", []):
            anchor(dict(c, test=aux, mode="positive"), root)

def verify(root, work, cases, log, provenance):
    prefix, env = shared.offline_env(work, root)
    tmp = work / "tmp"
    tmp.mkdir()
    env.update(TMPDIR=str(tmp), TMP=str(tmp), TEMP=str(tmp))

    def record(**fields):
        log.write(json.dumps(fields, ensure_ascii=False) + "\n")
        log.flush()
        os.fsync(log.fileno())

    def execute(c, stage, *, name=None, line=None):
        test = dict(c, test=name or c["test"])
        crate, target = shared.group(test)
        flags = ["--lib"] if target == "lib" else ["--bin", target.removeprefix("bin:")]
        args = ["test", "--offline", "--locked", "-j1", "-p", crate, *flags,
                "--", "--test-threads=1", "--exact", test["test"]]
        record(id=c["id"], stage=stage, argv=args, status="started")
        try:
            code, data = shared.capture(prefix + args, env, root)
        except subprocess.TimeoutExpired:
            record(id=c["id"], stage=stage, status="timeout")
            raise
        output = data.decode("utf-8", errors="replace")
        verdict = shared.assess(code, output, [test], line)
        record(id=c["id"], stage=stage, test=test["test"], status=verdict, code=code,
               output_sha256=shared.sha(data), expected_panic_line=line,
               matched_reason=c["reason"] if verdict == "预期红" else [],
               libtest=[r for r in output.splitlines() if r.startswith(("running ", "test result:", "test " + test["test"] + " ..."))])
        print(c["id"], stage, verdict, flush=True)
        return verdict == ("预期红" if line is not None else "通过")

    baseline = candidate.fingerprint(root)
    record(stage="start", **provenance, prepared_sha256=baseline,
           cases=shared.sha((HERE / "cases.json").read_bytes()), fixtures=shared.sha(PATCH.read_bytes()),
           selected=[c["id"] for c in cases])
    for c in cases:
        shared.require(execute(c, "原版"), c["id"] + " positive failed")
        for name in c.get("also_positive", []):
            shared.require(execute(c, "补充正控", name=name), c["id"] + " extra positive failed")
        if c["mode"] != "double":
            continue
        file = root / c["source"]
        shared.require(file.resolve().is_relative_to(root) and file.stat().st_nlink == 1, "non-isolated mutation")
        original = file.read_bytes()
        old, new = (c[k].encode() for k in ("before", "after"))
        shared.require(original.count(old) == 1, c["id"] + " change site")
        line = anchor(c, root, True)
        try:
            time.sleep(1.05)
            file.write_bytes(original.replace(old, new, 1))
            red = execute(c, "独立对照", line=line)
        finally:
            time.sleep(1.05)
            file.write_bytes(original)
            shared.require(file.read_bytes() == original, c["id"] + " restore")
        green = execute(c, "恢复正控")
        shared.require(red and green, c["id"] + " incomplete")
    shared.require(candidate.fingerprint(root) == baseline, "fixture baseline not restored")
    record(stage="complete", restored=baseline, count=len(cases))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["check", "list", "index", "patch", "run"], nargs="?", default="check")
    parser.add_argument("ids", nargs="*")
    inputs = parser.add_mutually_exclusive_group()
    inputs.add_argument("--ref", help="local commit or ref (default HEAD)")
    inputs.add_argument("--source", type=Path, help="local engine or repository directory, including uncommitted files")
    parser.add_argument("--repo", type=Path, help="local repository for --ref")
    parser.add_argument("--expect-sha", help="optional expected candidate fingerprint")
    parser.add_argument("--out", type=Path, help="receipt directory for run")
    args = parser.parse_intermixed_args()
    shared.require(not (args.repo and args.source), "--repo and --source select different input modes")
    cases = load_cases()
    if args.action == "index":
        shared.require(not args.ids, "index takes no IDs")
        sys.stdout.write(index_text(cases))
        return
    selected = [c for c in cases if not args.ids or c["id"] in args.ids]
    shared.require(not args.ids or len(args.ids) == len(selected), "unknown or duplicate ID")
    repo = args.repo or Path.cwd()
    ref = None if args.source else args.ref or "HEAD"
    with tempfile.TemporaryDirectory(dir=candidate.temp_parent(), prefix="p1-engine-") as d:
        work = Path(d)
        root, commit = candidate.materialize(work, repo, ref, args.source)
        digest = candidate.fingerprint(root)
        kind = "git" if commit else "directory"
        print(f"candidate={kind} commit={commit or '-'} sha256={digest}", file=sys.stderr)
        if args.expect_sha:
            shared.require(digest == args.expect_sha, "candidate fingerprint differs")
        apply_tests(root, selected)
        validate(selected, root)
        if args.action == "run":
            folder = args.out or candidate.temp_parent()
            folder.mkdir(parents=True, exist_ok=True)
            receipt = folder / ("receipt-" + uuid.uuid4().hex + ".jsonl")
            with receipt.open("x") as log:
                print(receipt, flush=True)
                verify(root, work, selected, log, dict(candidate_kind=kind, commit=commit, source_sha256=digest))
        elif args.action == "patch":
            shared.require(len(selected) == 1 and selected[0]["mode"] == "double", "select one paired case")
            c = selected[0]
            old = (root / c["source"]).read_text()
            sys.stdout.write(control_diff(c, old))
        elif args.action == "list":
            for c in selected:
                print(c["id"], c["mode"], c["test"], c["boundary"], sep="\t")
        else:
            prepared = candidate.fingerprint(root)
            check_controls(selected, root)
            shared.require(candidate.fingerprint(root) == prepared, "control round trip changed tree")
            print(f"prepared_sha256={prepared}")
            print(f"{len(selected)} unique IDs, {sum(c['mode']=='double' for c in selected)} paired. Candidate checks only.")


if __name__ == "__main__":
    main()
