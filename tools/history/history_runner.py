"""Check or run historical regressions on a private copy of a local candidate."""
import argparse
import difflib
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import uuid

sys.dont_write_bytecode = True
import candidate

HERE = Path(__file__).resolve().parent
SUITES = ("business", "query")


def require(ok, message):
    if not ok:
        raise ValueError(message)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def group(case):
    return case.get("test_crate", Path(case["source"]).parts[1]), case["target"]


def anchor_line(case, root, changed=False):
    path = root / case["test_file"]
    source = path.read_text()
    if changed and case["test_file"] == case["source"]:
        source = source.replace(case["before"], case["after"], 1)
    test = case["test"].split("::")[-1]
    code = rust_code(source)
    pattern = r"^([ ]*)#\[(?:tokio::)?test\]\n\1(?:async )?fn " + re.escape(test) + r"\("
    matches = list(re.finditer(pattern, code, re.M))
    require(len(matches) == 1, case["id"] + " expected one named #[test] in target")
    match = matches[0]
    end = re.search(r"^" + match[1] + r"\}", code[match.end():], re.M)
    require(end, case["id"] + " missing test end")
    body = source[match.start():match.end() + end.start()]
    anchor = case["anchor"]
    require(body.count(anchor) == 1, case["id"] + " ambiguous panic site")
    return source.count("\n", 0, match.start() + body.index(anchor)) + 1


def validate(cases, root):
    named = set()
    for case in cases:
        ident = case["id"]
        crate, target = group(case)
        src = Path(case["source"])
        require(src.parts[:3] == ("crates", crate, "src") and ".." not in src.parts, ident)
        test = Path(case["test_file"])
        require(test.parts[:2] == src.parts[:2] and ".." not in test.parts, ident)
        full = case["test"]
        if target == "lib" or target.startswith("bin:"):
            require(test.parts[:3] == ("crates", crate, "src"), ident)
            module = list(test.relative_to(Path("crates", crate, "src")).with_suffix("").parts)
            if module[-1] in ("lib", "main", "mod"):
                module.pop()
            prefix = full.split("::")[:-1]
            require(prefix[:len(module)] == module, ident + " module path")
            for nested in prefix[len(module):]:
                require("mod " + nested + " {" in (root / test).read_text(), ident + " module")
            if target.startswith("bin:"):
                require(target == "bin:" + crate and (root / "crates" / crate / "src/main.rs").is_file(), ident)
        else:
            require(test == Path("crates", crate, "tests", target + ".rs") and "::" not in full, ident)
        require((crate, target, full) not in named, ident + " shared exact test")
        named.add((crate, target, full))
        require((root / src).resolve().is_relative_to(root) and (root / test).resolve().is_relative_to(root), ident + " source paths")
        content = (root / src).read_text()
        old, new = case["before"], case["after"]
        require(old and new and old != new and content.count(old) == 1, ident + " change site")
        at = content.index(old)
        changed = content[:at] + new + content[at + len(old):]
        require(changed[:at] + old + changed[at + len(new):] == content, ident + " reverse")
        require(case["reason"] and all(case["reason"]), ident + " missing panic reason")
        anchor_line(case, root)
        anchor_line(case, root, changed=True)


def offline_env(work, root):
    env = os.environ.copy()
    cache = Path(env.get("CARGO_HOME") or Path.home() / ".cargo").expanduser().resolve()
    env.update(CARGO_HOME=str(cache), CARGO_TARGET_DIR=str(work / "target"),
               CARGO_NET_OFFLINE="true", CARGO_INCREMENTAL="0", CARGO_PROFILE_TEST_DEBUG="0",
               CARGO_TERM_COLOR="never", RUST_BACKTRACE="0")
    rustup = shutil.which("rustup")
    if rustup:
        # 'run' uses an installed toolchain. Never pass --install.
        manifest = (root / "rust-toolchain.toml").read_text()
        channel = re.search(r'^channel\s*=\s*"([^"]+)"', manifest, re.M)
        require(channel, "no Rust toolchain channel in candidate")
        return [rustup, "run", channel[1], "cargo"], env
    cargo = shutil.which("cargo")
    require(cargo, "missing local cargo")
    return [cargo], env


def capture(command, env, root):
    with subprocess.Popen(command, cwd=root, env=env, stdin=subprocess.DEVNULL,
                          stdout=subprocess.PIPE, stderr=subprocess.STDOUT, start_new_session=True) as proc:
        try:
            data, _ = proc.communicate(timeout=1800)
        except BaseException:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            proc.communicate()
            raise
        return proc.returncode, data


def assess(code, output, cases, line=None):
    if "could not compile" in output:
        return "编译错误"
    expected = sorted(c["test"] for c in cases)
    failed = line is not None
    n = len(expected)
    names = re.findall(r"^test (\S+) \.\.\. (\S+)$", output, re.M)
    if sorted(name for name, _ in names) != expected:
        if re.search(r"^running 0 tests$", output, re.M):
            return "零测试"
        return "未观察到完整的指定测试集合"
    if re.findall(r"^running (\d+) tests?$", output, re.M) != [str(n)]:
        return "实际测试数不符"
    errors = sum(status == "FAILED" for _, status in names)
    passed = sum(status == "ok" for _, status in names)
    summary = rf"^test result: {'FAILED' if errors else 'ok'}\. {passed} passed; {errors} failed; 0 ignored;"
    if passed + errors != n or code != (101 if errors else 0) or len(re.findall(summary, output, re.M)) != 1:
        return "退出码或测试汇总不符"
    if failed and not errors:
        return "负控存活"
    if errors and not failed:
        return "正控失败"
    if failed:
        c = cases[0]
        path = re.escape(c["test_file"])
        site = (r"^thread '" + re.escape(c["test"]) + r"'(?: \(\d+\))? panicked at "
                + r"(?:[^\n]*?/)?" + path + ":" + str(line) + r":\d+:\n")
        panic = re.search(site, output, re.M)
        if not panic or len(re.findall(r"^thread .* panicked at ", output, re.M)) != 1:
            return "panic 位置不符"
        message = output[panic.end():].split("\n\n", 1)[0]
        if not all(fragment in message for fragment in c["reason"]):
            return "panic 原因不符"
    return "预期红" if failed else "通过"


def witnesses(case):
    yield case
    if "companion" in case:
        yield {**case, **case["companion"]}


def run_selected(cases, root, work, out, provenance, *, locate=anchor_line):
    out.mkdir(parents=True, exist_ok=True)
    path = out / ("receipt-" + uuid.uuid4().hex + ".jsonl")
    with path.open("x") as receipt:
        def record(**fields):
            receipt.write(json.dumps(fields, ensure_ascii=False) + "\n")
            receipt.flush()
            os.fsync(receipt.fileno())

        print("回执", path, flush=True)
        record(stage="start", **provenance, ids=[c["id"] for c in cases])
        prefix, env = offline_env(work, root)

        def execute(batch, stage, line=None):
            crate, target = group(batch[0])
            if target == "lib":
                flags = ["--lib"]
            elif target.startswith("bin:"):
                flags = ["--bin", target[4:]]
            else:
                flags = ["--test", target]
            args = ["test", "--locked", "--offline", "-j1", "-p", crate, *flags,
                    "--", "--test-threads=1", "--exact", *(c["test"] for c in batch)]
            ids = [c["id"] for c in batch]
            record(stage=stage, ids=ids, argv=args, status="开始")
            try:
                code, data = capture(prefix + args, env, root)
            except subprocess.TimeoutExpired:
                record(stage=stage, ids=ids, status="超时")
                return False
            output = data.decode("utf-8", "replace")
            verdict = assess(code, output, batch, line)
            fields = dict(stage=stage, ids=ids, exit_code=code, status=verdict, output_sha256=sha(data))
            fields["observed"] = {
                name: status for name, status in re.findall(r"^test (\S+) \.\.\. (ok|FAILED|ignored)$", output, re.M)
                if name in {case["test"] for case in batch}
            }
            # Keep reviewable libtest output without copying unrelated compiler or process logs.
            fields["libtest_output"] = [
                row for row in output.splitlines()
                if re.fullmatch(r"running [0-9]+ tests?", row)
                or re.fullmatch(r"test result: (?:ok|FAILED)\. [0-9]+ passed; [0-9]+ failed; [0-9]+ ignored;"
                                r" [0-9]+ measured; [0-9]+ filtered out; finished in [0-9.]+s", row)
                or any(row == f"test {name} ... {status}" for name, status in fields["observed"].items())
            ]
            if line is not None:
                fields["expected_panic"] = [batch[0]["test_file"], line]
            if verdict == "预期红":
                fields.update(test=batch[0]["test"], panic_file=batch[0]["test_file"],
                              panic_line=line, matched=batch[0]["reason"])
            record(**fields)
            print(stage, ", ".join(ids), verdict, flush=True)
            return verdict == ("通过" if line is None else "预期红")

        groups = {}
        for c in cases:
            for test in witnesses(c):
                groups.setdefault(group(test), []).append(test)
        for batch in groups.values():
            require(execute(batch, "原版"), "正控失败；见回执")
        for c in cases:
            src = root / c["source"]
            require(src.resolve().is_relative_to(root) and src.stat().st_nlink == 1, "mutation file not isolated")
            original = src.read_bytes()
            targets = [(test, locate(test, root, changed=True)) for test in witnesses(c)]
            old = c["before"].encode()
            require(original.count(old) == 1, c["id"] + " changed before run")
            try:
                # Keep edits strictly newer than previous Cargo invocation on coarse clocks.
                time.sleep(1.05)
                src.write_bytes(original.replace(old, c["after"].encode(), 1))
                red = [execute([test], "单项负控", line) for test, line in targets]
            finally:
                time.sleep(1.05)
                src.write_bytes(original)
                require(src.read_bytes() == original, "restore mismatch")
                record(stage="源码恢复", ids=[c["id"]], sha256=sha(original))
            green = [execute([test], "恢复正控") for test, _ in targets]
            require(all(red) and all(green), c["id"] + " 未形成完整回执")
        require(candidate.fingerprint(root) == provenance["prepared_sha256"], "restored tree mismatch")
        record(stage="complete", restored_tree_sha256=provenance["prepared_sha256"], verified=len(cases))



# Mask literals and comments when locating fixture definitions. Keep offsets and newlines.
_RUST_TRIVIA = re.compile(
    r'//[^\n]*|/\*|\b(?:br|cr|r)(?P<hashes>\#*)".*?"(?P=hashes)'
    r'|"(?:\\.|[^"\\])*"|\'(?:\\(?:u\{[0-9a-fA-F_]+\}|x[0-9a-fA-F]{2}|.)|[^\\\'\n])\'',
    re.S,
)


def rust_code(text):
    pieces = []
    end = 0
    while (match := _RUST_TRIVIA.search(text, end)) is not None:
        pieces.append(text[end:match.start()])
        end = match.end()
        if match.group() == "/*":
            depth = 1
            for delimiter in re.finditer(r"/\*|\*/", text[end:]):
                depth += 1 if delimiter.group() == "/*" else -1
                if depth == 0:
                    end += delimiter.end()
                    break
            require(depth == 0, "unterminated Rust block comment")
        pieces.append(re.sub(r"[^\n]", " ", text[match.start():end]))
    return "".join(pieces) + text[end:]


def prepare_fixture(case, root, suite):
    ident = case["id"]
    path = (root / case["test_file"]).resolve()
    fixtures = suite / "fixtures"
    fixture = (suite / case["fixture"]).resolve()
    require(path.is_relative_to(root) and path.is_file() and path.stat().st_nlink == 1,
            ident + " fixture destination must be an isolated source file")
    require(fixture.is_relative_to(fixtures) and fixture.is_file(), ident + " fixture path")
    addon = fixture.read_text().strip()
    name = re.escape(case["test"].split("::")[-1])
    decl = re.compile(r"\bfn\s+(?:r#)?" + name + r"\b")
    addon_defs = list(decl.finditer(rust_code(addon)))
    require(len(addon_defs) == 1 and addon.startswith(("#[test]", "#[tokio::test]")),
            ident + " invalid positive fixture")
    # A moved test (including one pulled in by include!) must not be appended a second time.
    # Restrict this conservative name check to the case's crate. Other crates have separate targets.
    crate = root / "crates" / group(case)[0]
    for other in crate.rglob("*.rs"):
        if other != path:
            contents = other.read_text()
            if case["test"].split("::")[-1] in contents:
                require(not decl.search(rust_code(contents)), ident + " fixture also defined in " + str(other.relative_to(root)))
    text = path.read_text()
    code = rust_code(text)
    matches = list(decl.finditer(code))
    if not matches:
        with path.open("a") as f:
            f.write("\n\n" + addon + "\n")
        return "added"
    require(len(matches) == 1, ident + " duplicate fixture definitions in " + case["test_file"])
    offset = matches[0].start()
    start = offset - addon_defs[0].start()
    # The delivered additions are file-level tests. A same-name nested test is a conflict.
    require(start >= 0 and text.startswith(addon, start) and
            code.count("{", 0, offset) == code.count("}", 0, offset),
            ident + " candidate fixture differs in content or module: " + case["test_file"])
    return "reused"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["list", "check", "patch", "run"], default="check", nargs="?")
    parser.add_argument("ids", nargs="*")
    parser.add_argument("--suite", choices=(*SUITES, "all"), default="all")
    parser.add_argument("--repo", type=Path, help="local repository (default: current repository)")
    inputs = parser.add_mutually_exclusive_group()
    inputs.add_argument("--ref", help="local revision; defaults to HEAD")
    inputs.add_argument("--source", type=Path, help="include uncommitted files of a local engine workspace")
    parser.add_argument("--expect-sha", help="optional candidate content SHA-256 from check")
    parser.add_argument("--out", type=Path, help="receipt directory (default: system temporary directory)")
    args = parser.parse_intermixed_args()
    require(not (args.repo and args.source), "--repo and --source select different candidates")
    suites = SUITES if args.suite == "all" else (args.suite,)
    selected, owners, manifests = [], {}, {}
    for suite in suites:
        manifest = (HERE / suite / "cases.json").read_bytes()
        manifests[suite] = sha(manifest)
        for case in json.loads(manifest):
            ident = case["id"]
            require(ident not in owners, "duplicate ID " + ident)
            owners[ident] = suite
            if not args.ids or ident in args.ids:
                selected.append(case)
    require(not args.ids or len(selected) == len(args.ids), "unknown or duplicate ID")
    if args.action == "list":
        for c in selected:
            print(owners[c["id"]], c["id"], c["test"], sep="\t")
        return
    if args.action == "patch":
        require(len(selected) == 1, "select one defect ID")
    parent = candidate.temp_parent()
    with tempfile.TemporaryDirectory(prefix="p1-history-", dir=parent) as directory:
        work = Path(directory)
        root, commit = candidate.materialize(work, args.repo or Path.cwd(), args.ref, args.source)
        digest = candidate.fingerprint(root)
        print(f"commit={commit or '-'} source_sha256={digest}", file=sys.stderr)
        if args.expect_sha:
            require(digest == args.expect_sha, "candidate fingerprint changed; rerun check")
        fixtures = {}
        for c in selected:
            if "fixture" in c:
                fixtures[c["id"]] = prepare_fixture(c, root, HERE / owners[c["id"]])
        validate(selected, root)
        prepared = candidate.fingerprint(root)
        if args.action == "run":
            run_selected(selected, root, work, args.out or parent,
                         dict(commit=commit, source_sha256=digest, prepared_sha256=prepared,
                              manifests_sha256=manifests, fixtures=fixtures))
        elif args.action == "patch":
            c = selected[0]
            path = c["source"]
            src = (root / path).read_text()
            changed = src.replace(c["before"], c["after"], 1)
            sys.stdout.writelines(difflib.unified_diff(src.splitlines(True), changed.splitlines(True),
                                                      "a/" + path, "b/" + path))
        else:
            for c in selected:
                print(c["id"], c["test"], f"{c['test_file']}:{anchor_line(c, root, changed=True)}",
                      fixtures.get(c["id"], "existing"), sep="\t")
            print(f"checked={len(selected)} prepared_sha256={prepared}", file=sys.stderr)


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, subprocess.CalledProcessError) as err:
        sys.exit(str(err))
