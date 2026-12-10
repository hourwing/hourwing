"""Run cluster history controls with the portable p1-history runner."""
import argparse
import json
from pathlib import Path
import re
import sys
import tempfile

HERE = Path(__file__).resolve().parent
sys.dont_write_bytecode = True
sys.path.insert(0, str(HERE.parent))
import candidate
import history_runner as runner


def prepare(case, root):
    if "preamble" in case:
        # The two disk tests share an integration target and its setup functions.
        preamble = (HERE / case["preamble"]).read_bytes()
        target = root / case["test_file"]
        if target.is_file():
            runner.require(target.read_bytes().startswith(preamble), "replica test setup differs")
        else:
            with target.open("xb") as dst:
                dst.write(preamble)
    if "fixture" in case:
        return runner.prepare_fixture(case, root, HERE)
    return "existing"


def verify_site(case, root, sites):
    path = root / case["source"]
    original = path.read_bytes()
    text = original.decode()
    start = text.index(case["before"])  # validate() requires exactly one match.
    end = start + len(case["before"])
    code = runner.rust_code(text)
    name = re.escape(case["function"])
    decl = rf"^( *)(?:pub(?:\([^)]*\))? )?(?:(?:async|const|unsafe) )*fn {name}\b"
    owners = []
    for match in re.finditer(decl, code, re.M):
        close = re.search("^" + match[1] + r"\}", code[match.end():], re.M)
        if close and match.end() <= start and end <= match.end() + close.start():
            owners.append(match)
    runner.require(len(owners) == 1 and code[start:end] == case["before"], case["id"] + " wrong function or trivia")
    runner.require(all(end <= a or b <= start for a, b in sites.setdefault(path, [])), "overlapping controls")
    sites[path].append((start, end))
    expected_line = runner.anchor_line(case, root, changed=True)
    try:
        path.write_bytes((text[:start] + case["after"] + text[end:]).encode())
        runner.require(runner.anchor_line(case, root) == expected_line, case["id"] + " changed panic site")
    finally:
        path.write_bytes(original)
    runner.require(path.read_bytes() == original, case["id"] + " restore mismatch")
    return text.count("\n", 0, start) + 1, expected_line


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("check", "run"))
    parser.add_argument("ids", nargs="*")
    inputs = parser.add_mutually_exclusive_group()
    inputs.add_argument("--repo", type=Path)
    inputs.add_argument("--source", type=Path, help="local engine directory or source tree")
    parser.add_argument("--ref", help="local Git revision (default HEAD)")
    parser.add_argument("--expect-sha", help="candidate engine fingerprint from check")
    parser.add_argument("--out", type=Path, help="receipt directory for run")
    args = parser.parse_intermixed_args()
    runner.require(not (args.source and args.ref), "--source and --ref select different inputs")
    manifest = (HERE / "cases.json").read_bytes()
    cases = json.loads(manifest)
    runner.require(len({c["id"] for c in cases}) == len(cases) == 16, "invalid cluster inventory")
    selected = [c for c in cases if not args.ids or c["id"] in args.ids]
    runner.require(not args.ids or len(selected) == len(args.ids), "unknown or duplicate ID")
    parent = candidate.temp_parent()
    with tempfile.TemporaryDirectory(dir=parent, prefix="cluster-history-") as tmp:
        work = Path(tmp)
        root, commit = candidate.materialize(work, args.repo or Path.cwd(), args.ref, args.source)
        digest = candidate.fingerprint(root)
        runner.require(not args.expect_sha or args.expect_sha == digest, "candidate fingerprint mismatch")
        fixtures = {c["id"]: prepare(c, root) for c in selected}
        runner.validate(selected, root)
        prepared = candidate.fingerprint(root)
        sites = {}
        print(f"commit={commit or '-'} source_sha256={digest}")
        for c in selected:
            line, panic = verify_site(c, root, sites)
            print(c["id"], fixtures[c["id"]], f"{c['source']}:{line} {c['function']}",
                  f"{c['test_file']}:{panic} {c['test']}", sep="\t")
        runner.require(candidate.fingerprint(root) == prepared, "round-trip changed prepared candidate")
        print(f"checked={len(selected)} prepared_sha256={prepared}", flush=True)
        if args.action == "run":
            runner.run_selected(selected, root, work, args.out or parent, dict(
                commit=commit, source_sha256=digest, prepared_sha256=prepared,
                manifests_sha256={"cluster": runner.sha(manifest)}, fixtures=fixtures))


if __name__ == "__main__":
    main()
