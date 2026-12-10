"""Prepare reversible storage controls in one local engine archive."""
import argparse
import json
import os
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

ROWS = [54, 73, 74, 84, 85, 98, 99, 100, 101, 106, 107, 108, 109, 127]


def prepare(root, cases):
    # One reviewed patch for both the normal Cargo entry and old private archives.
    cmd = ["git", "apply", "-p2", "--whitespace=error"]
    patch = str(HERE / "normal-tests.patch")
    env = dict(os.environ, GIT_CEILING_DIRECTORIES=str(root.parent))
    installed = subprocess.run(cmd + ["--reverse", "--check", patch], cwd=root,
                               env=env, capture_output=True).returncode == 0
    if not installed:
        subprocess.run(cmd + ["--check", patch], cwd=root, env=env, check=True)
        subprocess.run(cmd + [patch], cwd=root, env=env, check=True)
    states = {"normal_patch": "installed" if installed else "added"}
    # H2 and H7 already ship as normal positives in the engine kit. Import only
    # their own complete test definitions, preserving the reviewed code verbatim.
    engine_patch = (HERE.parent / "engine/fixed-tests.patch").read_text()
    for c in cases:
        if c["row"] not in (107, 108):
            continue
        path = root / c["test_file"]
        block = next(b for b in re.split(r"(?=^--- a/)", engine_patch, flags=re.M)
                     if b.startswith("--- a/" + c["test_file"] + "\n"))
        additions = "\n".join(s[1:] if s.startswith("+") else "<context>"
                              for s in block.splitlines())
        name = c["test"].split("::")[-1]
        pattern = (r"^( *)#\[(?:tokio::)?test\]\n\1(?:async )?fn " + name
                   + r"\(\) \{.*?^\1}")
        bodies = list(re.finditer(pattern, additions, re.M | re.S))
        shared.require(len(bodies) == 1 and "<context>" not in bodies[0][0], name)
        fixture = bodies[0][0]
        src = path.read_text()
        if re.search(r"\bfn " + name + r"\b", shared.rust_code(src)):
            shared.require(src.count(fixture) == 1, name + " installed test differs")
            states[name] = "installed"
        else:
            if c["row"] == 108:
                marker = "    type Series = (Vec<(String, String)>, Vec<(u64, i64)>);"
                shared.require(src.count(marker) == 1, "missing remote tests module marker")
                src = src.replace(marker, fixture + "\n\n" + marker)
            else:
                src += "\n" + fixture + "\n"
            path.write_text(src)
            states[name] = "added"
    return states


def function(text, name, anchor, test=False):
    code = shared.rust_code(text)
    attr = r"#\[(?:tokio::)?test\]\n\1" if test else ""
    decl = (r"^( *)" + attr + r"(?:pub(?:\([^)]+\))? )?(?:async )?fn " + re.escape(name) + r"\b")
    hits = []
    definitions = list(re.finditer(decl, code, re.M))
    if test:
        shared.require(len(definitions) == 1, name + " ambiguous test declaration")
    for match in definitions:
        end = re.search(r"^" + match[1] + r"}[ \t]*$", code[match.end():], re.M)
        if not end:
            continue
        body = text[match.start():match.end() + end.end()]
        if anchor in body:
            shared.require(body.count(anchor) == 1, name + " ambiguous anchor")
            loc = match.start() + body.index(anchor)
            shared.require(code[loc:loc + len(anchor)].strip(), name + " anchor in trivia")
            hits.append((shared.sha(body.encode()), 1 + text.count("\n", 0, loc)))
    shared.require(len(hits) == 1, name + " needs one active definition and anchor")
    return hits[0]


def witness(c, root, *, changed=False):
    src = (root / c["test_file"]).read_text()
    if changed and c["source"] == c["test_file"]:
        src = src.replace(c["before"], c["after"], 1)
    leaf = c["test"].split("::")[-1]
    digest, declaration = function(src, leaf, "fn " + leaf + "(", test=True)
    # External modules come from the Cargo source path; account for inline test modules too.
    file = Path(c["test_file"])
    parts = list(file.relative_to(Path("crates", c["test_crate"], "src")).with_suffix("").parts)
    if parts[-1] in ("lib", "main", "mod"):
        parts.pop()
    code = shared.rust_code("".join(src.splitlines(True)[:declaration - 1]))
    for mod in re.finditer(r"\bmod\s+(\w+)\s*\{", code):
        depth = 1
        for brace in re.finditer(r"[{}]", code[mod.end():]):
            depth += 1 if brace[0] == "{" else -1
            if not depth:
                break
        if depth:
            parts.append(mod[1])
    shared.require(parts + [leaf] == c["test"].split("::"), "unexpected module for " + leaf)
    shared.require(digest == c["test_sha256"], "unreviewed normal test: " + leaf)
    owner = c.get("panic_fn", leaf)
    assertion, line = function(src, owner, c["anchor"], test=owner == leaf)
    shared.require(assertion == c.get("helper_sha256", digest), "changed assertion owner: " + owner)
    return dict(test=c["test"], crate=c["test_crate"], target=c["target"],
                file=c["test_file"], test_sha256=digest, assertion_function_sha256=assertion, line=line)


def verify(root, c):
    path = root / c["source"]
    data = path.read_bytes()
    old, new = c["before"].encode(), c["after"].encode()
    shared.require(data.count(old) == 1 and old != new, c["id"] + " mutation site")
    function(data.decode(), c["function"], c["before"])
    mutant = data.replace(old, new)
    shared.require(mutant.count(new) == 1 and mutant.replace(new, old) == data, "ambiguous inverse")
    function(mutant.decode(), c["function"], c["after"])
    tests = list(shared.witnesses(c))
    original = [witness(t, root) for t in tests]
    red = [witness(t, root, changed=True) for t in tests]
    try:
        path.write_bytes(mutant)
        shared.require(red == [witness(t, root) for t in tests], "predicted red line differs")
        for a, b in zip(original, red):
            shared.require(dict(a, line=b["line"]) == b, "control changed the test")
    finally:
        path.write_bytes(data)
    shared.require(path.read_bytes() == data and [witness(t, root) for t in tests] == original,
                   "restoration failed")
    return dict(row=c["row"], id=c["id"], source=c["source"], function=c["function"],
                original_sha256=shared.sha(data), mutant_sha256=shared.sha(mutant),
                restored_sha256=shared.sha(path.read_bytes()), original=original, red=red, restored=original)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("action", choices=["check", "run"])
    source = p.add_mutually_exclusive_group()
    source.add_argument("--repo", type=Path)
    source.add_argument("--source", type=Path)
    p.add_argument("--ref")
    p.add_argument("--row", type=int, action="append")
    p.add_argument("--out", type=Path, help="run receipt directory")
    p.add_argument("--report", type=Path, help="write a new preparation JSON")
    args = p.parse_args()
    shared.require(not (args.source and args.ref), "--ref needs a repository")
    cases = json.loads((HERE / "cases.json").read_text())
    shared.require([c["row"] for c in cases] == ROWS and
                   len({(c["source"], c["before"]) for c in cases}) == len(ROWS), "storage manifest")
    if args.row:
        shared.require(set(args.row) <= set(ROWS), "unknown row")
        cases = [c for c in cases if c["row"] in args.row]
    parent = candidate.temp_parent()
    with tempfile.TemporaryDirectory(prefix="storage-history-", dir=parent) as tmp:
        work = Path(tmp)
        root, ref = candidate.materialize(work, args.repo or Path.cwd(), args.ref or "b22440b", args.source)
        raw = candidate.fingerprint(root)
        states = prepare(root, cases)
        prepared = candidate.fingerprint(root)
        proofs = [verify(root, c) for c in cases]
        shared.require(candidate.fingerprint(root) == prepared, "prepared tree restoration failed")
        files = sorted({c["source"] for c in cases} |
                       {w["test_file"] for c in cases for w in shared.witnesses(c)})
        report = dict(commit=ref, source_sha256=raw, prepared_sha256=prepared, fixtures=states,
                      files_sha256={"engine/" + k: shared.sha((root / k).read_bytes()) for k in files},
                      rows=proofs)
        if args.report:
            with args.report.open("x") as f:
                json.dump(report, f, ensure_ascii=False, indent=2)
                f.write("\n")
        if args.action == "run":
            shared.run_selected(cases, root, work, args.out or parent, report,
                                locate=lambda c, r, changed: witness(c, r, changed=changed)["line"])
        print(f"prepared {len(proofs)} rows; {sum(len(q['red']) for q in proofs)} exact tests; {prepared}")


if __name__ == "__main__":
    main()
