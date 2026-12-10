#!/usr/bin/env python3
"""Serial, local P0-B controls and mutants. The default action never starts Cargo."""
import argparse
import datetime
import fcntl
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

from assessment import M5_OLD_WITNESS, assess
from historical import HistoricalStage
from source_edits import resolve_case, rust_test
from candidate_archive import archive_candidate, protect_git_inputs
from cases import CASES, CRATE, REVIEW, SIM
from kit_common import (Invalid, atomic, cargo_argv, collect, file_map, map_hash, regular,
                        require, sha, verify_tree, write_json)


ROOT = Path(__file__).resolve().parent
OVERLAYS = {CRATE + "tests/p0b_probes.rs": "probes.rs"}
M5_OLD = (REVIEW, "retry_on_second_successor_before_backfill")
M5_EARLY = next((c.target, c.test) for c in CASES if c.id == "M05")
LEDGER_LINE = re.compile(r"P0B_M05 tag=9 scope=([0-9]+) tablet=1 node=3 original=\(1,1\) copies=([0-9]+) "
                         r"observed=(?:None|Some\(\(([0-9]+), ([0-9]+)\)\)) same_payload=(true|false)")
M5_ANCHOR = "assert_eq!((retry.2, retry.3), (original, true));"
M5_SIG = (r'assertion `left == right` failed\s+left: \(SubBatchReceipt \{ epoch: Epoch\(3\), '
          r'tablet_seq: TabletSeq\(2\) \}, false\)\s+right: \(SubBatchReceipt \{ epoch: Epoch\(1\), '
          r'tablet_seq: TabletSeq\(1\) \}, true\)')
PIN = "1.88.0"
MAX_PANIC = 8192
EXCERPT_LIMIT = 2048


PORTABLE_FILES = ("run.py", "assessment.py", "cases.py", "kit_common.py", "source_edits.py", "candidate_archive.py", "historical.py", "probes.rs")


def kit_file(name):
    if name == "probes.rs":
        return ROOT.parents[1] / CRATE / "tests/p0b_probes.rs"
    return ROOT / name


def verify_kit():
    pins = json.loads(regular(ROOT / "pins.json"))
    for name in PORTABLE_FILES:
        require(sha(regular(kit_file(name))) == pins[name], "kit pin mismatch: " + name)
    return pins


def expected_files(manifest, pins):
    files = manifest["files"]
    require(map_hash(files) == manifest["tree_sha256"], "candidate manifest mismatch")
    for dest, name in OVERLAYS.items():
        require(dest not in files or files[dest] == pins[name], "candidate contains a different probe: " + dest)
    return {**files, **{dest:pins[name] for dest,name in OVERLAYS.items()}}


def make_work(path, expected, snapshot):
    shutil.copytree(snapshot, path)
    for dest, name in OVERLAYS.items():
        if not (path / dest).exists():
            shutil.copyfile(kit_file(name), path / dest)
    verify_tree(path, expected)


def tests_for(cases):
    return list(dict.fromkeys(key for c in cases for key in ((c.target, c.test), *c.controls)))


def review_inputs(tree, cases, output):
    changes, matches = {}, {}
    for c in cases:
        try:
            require(c.path in {CRATE + "src/control_plane.rs", CRATE + "src/runtime.rs", SIM}, "edit outside source allowlist")
            original = regular(tree / c.path)
            resolved, variant, counts = resolve_case(c, original)
            for spec in resolved.controls:
                rust_test(tree, spec)
            rust_test(tree, (resolved.target, resolved.test), resolved.assertion)
            if c.id == "M05":
                rust_test(tree, M5_OLD, M5_ANCHOR)
            re.compile(resolved.signature)
            changes[c.id] = resolved, variant
            matches[c.id] = dict(state="unique", file=c.path, original_sha256=sha(original),
                                 mutant_sha256=sha(variant), edits=len(resolved.edits),
                                 injection_layout=resolved.layout, match_counts=counts)
        except (ValueError, Invalid, OSError) as exc:
            matches[c.id] = dict(state="incompatible", file=c.path,
                                 reason=str(exc) if isinstance(exc, Invalid) else type(exc).__name__)
    write_json(output / "rematch.json", matches)
    missing = [c.id for c in cases if c.id not in changes]
    require(not missing, "candidate needs new semantic match: " + ", ".join(missing))
    return changes


def tool_output(command, env):
    try:
        proc = subprocess.run(command, env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                              stderr=subprocess.DEVNULL, timeout=10)
    except (OSError, subprocess.TimeoutExpired):
        return b""
    return proc.stdout.rstrip(b"\r\n") if proc.returncode == 0 else b""


def local_toolchain_dirs(rustup, env):
    if rustup:
        raw = tool_output([rustup, "which", "--toolchain", PIN, "cargo"], env)
        cargo = Path(os.fsdecode(raw))
        if cargo.is_absolute() and cargo.name == "cargo" and b"\n" not in raw and b"\0" not in raw:
            yield cargo.parent
    # The Python interpreter may be running under translation. Use the actual executables
    # to check local installations, including toolchains with a different host architecture.
    root = Path(env.get("RUSTUP_HOME") or Path.home() / ".rustup")
    for installation in sorted((root / "toolchains").glob(PIN + "-*")):
        yield installation / "bin"
    installed = shutil.which("rustc")
    if installed:
        yield Path(installed).parent
        yield Path(installed).resolve().parent


def cargo_tools(arg):
    rustup = shutil.which("rustup")
    # These settings apply only to lookup and version probes. Even rustup versions
    # without auto-install control have only a local, empty distribution source.
    local_only = Path(os.devnull).as_uri()
    env = dict(os.environ, RUSTUP_AUTO_INSTALL="0", RUSTUP_DIST_SERVER=local_only,
               RUSTUP_UPDATE_ROOT=local_only, CARGO_NET_OFFLINE="true")
    candidates = [Path(arg)] if arg else local_toolchain_dirs(rustup, env)
    seen = set()
    for path in candidates:
        directory = path.resolve()
        if directory in seen:
            continue
        seen.add(directory)
        tools = [directory / name for name in ("cargo", "rustc", "rustdoc")]
        if not all(tool.is_file() and os.access(tool, os.X_OK) for tool in tools):
            continue
        # rustup proxies may be hard links. Running them in the archived source could
        # select a different toolchain from the one whose version was checked here.
        proxies = [directory / "rustup"]
        if rustup:
            proxies.append(Path(rustup))
        if any(tool.resolve().name == "rustup" for tool in tools):
            continue
        if any(proxy.is_file() and tool.samefile(proxy) for proxy in proxies for tool in tools):
            continue
        if all(tool_output([tool, "--version"], env).split()[:2] == [tool.name.encode(), PIN.encode()] for tool in tools):
            return directory
    raise Invalid("supply the installed Rust " + PIN + " bin directory with --toolchain-bin")


def sparse_path(name):
    if len(name) < 3:
        return str(len(name)) + "/" + name
    if len(name) == 3:
        return "3/" + name[0] + "/" + name
    return name[:2] + "/" + name[2:4] + "/" + name


def seed_cache(source, destination, lock, namespace):
    # Seed only public index records and checksum-verified archives named by the pinned lockfile.
    # Cargo gets its own writable home; no user config, tokens, credential helpers or registry URLs are imported.
    registry = source / "registry"
    index = Path("index") / namespace
    cache = Path("cache") / namespace
    require((registry / index / ".cache").is_dir(), "local crates.io sparse index missing")
    dst = destination / "registry"
    (dst / index / ".cache").mkdir(parents=True, exist_ok=True)
    (dst / cache).mkdir(parents=True, exist_ok=True)
    atomic(dst / index / "config.json", b'{"dl":"https://static.crates.io/crates"}\n')
    for package in lock.read_text().split("[[package]]")[1:]:
        data = dict(re.findall(r'^(name|version|source|checksum) = "([^"]+)"$', package, re.M))
        if "source" not in data:
            continue
        require(data["source"] == "registry+https://github.com/rust-lang/crates.io-index", "non-crates.io dependency")
        name = data["name"]
        idx = index / ".cache" / sparse_path(name)
        if (registry / idx).is_file() and not (dst / idx).is_file():
            (dst / idx).parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(registry / idx, dst / idx)
        blob = cache / (name + "-" + data["version"] + ".crate")
        if (dst / blob).is_file():
            require(sha(regular(dst / blob)) == data["checksum"], "invalid offline package cache")
        elif (registry / blob).is_file():
            raw = (registry / blob).read_bytes()
            require(sha(raw) == data["checksum"], "archive checksum mismatch")
            atomic(dst / blob, raw)
        # Optional foreign-target packages need not have been fetched locally.


class Transcript:
    def __init__(self, spec, site):
        self.suite, self.test = spec
        self.rel, self.line = site
        self.runs, self.tests, self.summaries = [], [], []
        self.panics, self.body = [], []
        self.in_panic = False
        self.built = set()
        self.compile_error = False
        self.error_codes = set()
        self.size = 0
        self.digest = hashlib.sha256()
        self.ledger = []

    def consume(self, raw):
        line = raw.decode("utf-8", "replace").rstrip("\r\n")
        if (self.suite, self.test) == M5_EARLY and (m := LEDGER_LINE.fullmatch(line)):
            self.ledger.append(dict(client_tag=9, scope=int(m[1]), tablet=1, secondary=3,
                                    original_receipt=[1, 1], matching_entries=int(m[2]),
                                    observed_receipt=[int(m[3]), int(m[4])] if m[3] else None, same_payload=m[5] == "true"))
            return
        if line.startswith("{"):
            try:
                record = json.loads(line)
            except ValueError:
                record = {}
            if not isinstance(record, dict):
                return
            if record.get("reason") == "compiler-artifact" and record.get("fresh") is False:
                self.built.add(record.get("target", {}).get("name"))
            if record.get("reason") == "compiler-message" and record.get("message", {}).get("level") == "error":
                self.compile_error = True
                code = (record["message"].get("code") or {}).get("code", "")
                if re.fullmatch(r"E[0-9]{4}", code):
                    self.error_codes.add(code)
            if record.get("reason"):
                return
        if m := re.fullmatch(r"running (\d+) tests?", line):
            self.runs.append(int(m[1]))
        if m := re.fullmatch(r"test (\S+) \.\.\. (ok|FAILED|ignored)", line):
            self.tests.append((m[1], m[2]))
        if m := re.fullmatch(r"test result: (ok|FAILED)\. (\d+) passed; (\d+) failed; (\d+) ignored; (\d+) measured; (\d+) filtered out; finished in .+", line):
            self.summaries.append((m[1], *map(int, m.groups()[1:5])))
            self.in_panic = False
        if m := re.fullmatch(r"thread '([^']+)'(?: \(\d+\))? panicked at (.+):(\d+):(\d+):", line):
            norm = m[2].replace("\\", "/")
            rel = self.rel.removeprefix("engine/")
            self.panics.append((m[1], norm == rel or norm.endswith("/" + rel), int(m[3])))
            self.in_panic = True
            return
        if line in {"failures:", "stack backtrace:"} or line.startswith("note:"):
            self.in_panic = False
        if self.in_panic and sum(map(len, self.body)) < MAX_PANIC:
            self.body.append(line[:MAX_PANIC - sum(map(len, self.body))])
        if line.startswith("error: could not compile"):
            self.compile_error = True

    def classify(self, rc, timed_out, signature, expected_build=None):
        if timed_out:
            return "timeout"
        if self.compile_error:
            return "compile_error"
        if self.runs != [1] or len(self.tests) != 1 or self.tests[0][0] != self.test:
            return "incomplete_or_wrong_test"
        if expected_build and expected_build not in self.built:
            return "rebuild_unconfirmed"
        if rc == 0 and self.tests == [(self.test, "ok")] and self.summaries == [("ok", 1, 0, 0, 0)] and not self.panics:
            if (self.suite, self.test) == M5_EARLY and not self.early_readback(green=True):
                return "ledger_readback_unconfirmed"
            return "green"
        if rc != 101 or self.tests != [(self.test, "FAILED")] or self.summaries != [("FAILED", 0, 1, 0, 0)]:
            return "incomplete_or_wrong_status"
        if not signature or self.panics != [(self.test, True, self.line)]:
            return "other_failure"
        if not re.search(signature, "\n".join(self.body), re.S):
            return "other_failure"
        if (self.suite, self.test) == M5_EARLY and not self.early_readback(green=False):
            return "ledger_readback_unconfirmed"
        return "expected_assertion_red"

    def early_readback(self, green):
        if len(self.ledger) != 1:
            return False
        entry = self.ledger[0]
        actual = entry["matching_entries"], entry["observed_receipt"], entry["same_payload"]
        return actual == ((1, [1, 1], True) if green else (0, None, False))


def run_command(tree, target, env, spec, site, timeout, release, signature=None, witness=None, build=None):
    cmd = cargo_argv(env["P0B_CARGO"], target, spec[0], release, exact=spec[1])
    if spec == M5_EARLY:
        cmd.append("--show-output")
    t = Transcript(spec, site)
    rc, timed_out, elapsed = collect(cmd, tree / "engine", env, timeout, t)
    result = t.classify(rc, timed_out, signature, build)
    # Reconstruct only harness fields and literal excerpts on a finite allowlist.
    lines = []
    if len(t.runs) == 1:
        lines.append(f"running {t.runs[0]} test(s)")
    if len(t.tests) == 1 and t.tests[0][0] == spec[1]:
        lines.append("test " + spec[1] + " ... " + t.tests[0][1])
    if len(t.panics) == 1 and t.panics[0][:2] == (spec[1], True):
        lines.append(f"panic {Path(site[0]).name}:{t.panics[0][2]}")
    if t.error_codes:
        lines.append("compiler " + " ".join(sorted(t.error_codes)[:5]))
    body = "\n".join(t.body)
    if result == "expected_assertion_red":
        if spec[0] == REVIEW and spec[1].startswith("http_"):
            fields = (r'"42"', r'after=200(?: OK)?', r'"result":\[\]')
        elif spec[0] == REVIEW and spec[1].startswith("retry_cannot"):
            fields = (r"secondary still offline, committed=0, retry=Ok", r"tablet_seq: TabletSeq\(1\)")
        elif spec[0] == REVIEW and spec[1].startswith("rejected_bootstrap"):
            fields = (r"left: \(\d+, 2,", r"right: \(\d+, 1,")
        else:
            # These signatures consist only of fixed fixture text, local types and small numeric fields.
            fields = (signature,)
        for field in fields:
            hit = re.search(field, body, re.S)
            if hit:
                lines.append(" ".join(hit[0].split())[:185])
    return dict(safe_lines=lines, test=spec[1], target=spec[0], outcome=result, exit=rc,
                duration_s=elapsed, stream_bytes=t.size, stream_sha256=t.digest.hexdigest(),
                ran_one=t.runs == [1], named_result=t.tests[0][1] if len(t.tests)==1 and t.tests[0][0]==spec[1] else None,
                panic_at_expected_assertion=bool(site[1] and t.panics == [(spec[1], True, site[1])]),
                rebuilt_expected=(build in t.built) if build else None,
                ledger_readback=t.ledger[0] if len(t.ledger) == 1 else None,
                matched_excerpt=witness if result == "expected_assertion_red" else None)


def safe_excerpt(record):
    lines = [record["id"], "source sha256 " + record["original_sha256"], "state " + record["state"]]
    for label in ("mutation", "legacy_mutation", "restored_control", "legacy_restored_control"):
        run = record.get(label)
        if not run:
            continue
        lines.append(f'{label} {run["target"]}::{run["test"]} exit={run["exit"]} {run["outcome"]}')
        lines.extend(run.get("safe_lines", []))
        if run["matched_excerpt"]:
            lines.append(run["matched_excerpt"])
    return ("\n".join(lines) + "\n").encode()


def save_case(directory, record):
    if record["id"] == "M05":
        folder = directory / "M05"
        folder.mkdir(exist_ok=True)
        for label, spec, prefix, mutant_key, recovery_key, oracle_sha in (
            ("early", (record["target"], record["test"]), "", "mutation", "restored_control", record["test_sha256"]),
            ("upstream", M5_OLD, "legacy_", "legacy_mutation", "legacy_restored_control", record["legacy_test_sha256"]),
        ):
            observation = dict(
                test=test_id(spec), test_sha256=oracle_sha, original_sha256=record["original_sha256"],
                mutant_sha256=record["mutant_sha256"], restored_sha256=record["restored_sha256"],
                test_sha256_readback=record.get(prefix + "test_sha256_after"),
                test_sha256_restored=record.get(prefix + "test_sha256_restored"),
                clean_before=record.get("baseline_outcomes", {}).get(test_id(spec), "not_run"),
                mutant=record.get(mutant_key, {}).get("outcome", "not_run"),
                clean_after=record.get(recovery_key, {}).get("outcome", "not_run"))
            if label == "early":
                observation["ledger_readback"] = dict(clean_before=record.get("baseline_ledger"),
                    mutant=record.get(mutant_key, {}).get("ledger_readback"),
                    clean_after=record.get(recovery_key, {}).get("ledger_readback"))
            write_json(folder / (label + ".json"), observation)
    raw = safe_excerpt(record)
    if len(raw) > EXCERPT_LIMIT:
        raw = raw[:EXCERPT_LIMIT - 13] + b"\n[truncated]\n"
    atomic(directory / (record["id"] + ".txt"), raw)
    write_json(directory / (record["id"] + ".json"), record)


def base_record(case, expected, variant, tree):
    spec = (case.target, case.test)
    test_file, line = rust_test(tree, spec, case.assertion)
    controls = [test_id(key) for key in (spec, *case.controls)]
    legacy_file = rust_test(tree, M5_OLD)[0] if case.id == "M05" else None
    return dict(legacy_test_sha256=expected[legacy_file] if legacy_file else None,
                id=case.id, source=case.path, original_sha256=expected[case.path], mutant_sha256=sha(variant),
                target=case.target, test=case.test, test_file=test_file, test_sha256=expected[test_file],
                injection_layout=case.layout,
                assertion_line=line, controls=controls, matched_edits=len(case.edits),
                clean_tree_sha256=map_hash(expected), state="pending", restored_sha256=None)


def test_id(spec):
    return spec[0] + "::" + spec[1]


def execute_case(case, record, tree, expected, variant, invoke, output, history=None, env=None):
    spec = (case.target, case.test)
    site = (record["test_file"], record["assertion_line"])
    path = tree / case.path
    original = regular(path)
    verify_tree(tree, expected)
    require(sha(original) == record["original_sha256"], "original no longer matches pin")
    changed = dict(expected, **{case.path: sha(variant)})
    build = "hourwing_cluster"
    try:
        atomic(path, variant)
        verify_tree(tree, changed)
        record["before_test_sha256"] = sha(regular(path))
        if invoke:
            record["mutation"] = invoke(spec, site, case.signature, case.witness, build)
            verify_tree(tree, changed)
            if case.id == "M05":
                old_site = rust_test(tree, M5_OLD, M5_ANCHOR)
                record["legacy_mutation"] = invoke(M5_OLD, old_site, M5_SIG, M5_OLD_WITNESS, None)
                verify_tree(tree, changed)
            if history and case.id.startswith("M"):
                stage = history.variant(case, record, changed, env)
                record["historical_original_targets"] = stage["state"]
                record["historical_reference_observed"] = stage["reference_observed"]
                record["supplementary_fixed_replays"] = stage["fixed_state"]
    finally:
        try:
            record["after_test_sha256"] = sha(regular(path))
            record["test_sha256_after"] = sha(regular(tree / site[0]))
            if case.id == "M05":
                record["legacy_test_sha256_after"] = sha(regular(tree / rust_test(tree, M5_OLD)[0]))
            verify_tree(tree, changed)
            record["mutated_tree_verified_on_readback"] = True
        finally:
            atomic(path, original)
            record["restored_sha256"] = sha(regular(path))
            record["state"] = "restore_unverified"
            save_case(output, record)
            verify_tree(tree, expected)
            record["restored_tree_verified"] = True
            record["test_sha256_restored"] = sha(regular(tree / site[0]))
            if case.id == "M05":
                record["legacy_test_sha256_restored"] = sha(regular(tree / rust_test(tree, M5_OLD)[0]))
            if history and case.id.startswith("M"):
                history.restored(case, record, regular(path))
            record["state"] = "restored"
            save_case(output, record)
    if not invoke:
        record["state"] = "prepared_no_rust"
    else:
        record["restored_control"] = invoke(spec, site, None, None, build)
        verify_tree(tree, expected)
        if case.id == "M05":
            record["legacy_restored_control"] = invoke(M5_OLD, rust_test(tree, M5_OLD), None, None, None)
            verify_tree(tree, expected)
        if record["restored_control"]["outcome"] != "green" or (
            case.id == "M05" and record["legacy_restored_control"]["outcome"] != "green"
        ):
            record["state"] = "restored_control_failed"
        elif case.id == "M05" and record["legacy_mutation"]["outcome"] not in {"green", "expected_assertion_red"}:
            record["state"] = "legacy_outcome_unresolved"
        else:
            record["state"] = record["mutation"]["outcome"]
    save_case(output, record)
    return record["state"]


BUILD_SETTINGS = {
    "CARGO_NET_OFFLINE":"true", "CARGO_BUILD_JOBS":"1", "CARGO_INCREMENTAL":"0",
    "CARGO_PROFILE_TEST_DEBUG":"0", "RUST_TEST_THREADS":"1", "TOKIO_WORKER_THREADS":"1",
    "RUST_BACKTRACE":"0", "RUST_TEST_NOCAPTURE":"0", "CARGO_TERM_COLOR":"never",
}


def cargo_env(target, tree, scratch, opt):
    bin_dir = cargo_tools(opt.toolchain_bin)
    target.mkdir(parents=True, exist_ok=True)
    dest = opt.cargo_home
    dest.mkdir(parents=True, exist_ok=True)
    if opt.cache_source or not any(dest.iterdir()):
        source = Path(opt.cache_source or os.environ.get("CARGO_HOME", Path.home() / ".cargo")).resolve()
        if source != dest:
            for idx in sorted((source / "registry/index").glob("index.crates.io-*")):
                if (idx / ".cache").is_dir():
                    seed_cache(source, dest, tree / "engine/Cargo.lock", idx.name)
    tmp = scratch / "tmp"
    tmp.mkdir()
    # Inherit the workstation environment. Only Cargo/test settings and local temp storage are overridden.
    env = os.environ.copy()
    for key in tuple(env):
        if key.startswith(("HOURWING_G6_", "CARGO_PROFILE_")) or key in (
                "RUSTFLAGS", "CARGO_ENCODED_RUSTFLAGS", "RUSTC_WRAPPER", "RUSTC_WORKSPACE_WRAPPER"):
            env.pop(key)
    env.update(BUILD_SETTINGS)
    env.update(PATH=str(bin_dir) + os.pathsep + env.get("PATH", os.defpath), CARGO_HOME=str(dest),
               CARGO_TARGET_DIR=str(target), RUSTC=str(bin_dir / "rustc"), RUSTDOC=str(bin_dir / "rustdoc"),
               P0B_CARGO=str(bin_dir / "cargo"), TMPDIR=str(tmp))
    return env


def run_campaign(opt, selected, output, target, manifest, expected, snapshot):
    summary = dict(mode=opt.action, suite=opt.suite, candidate_head=manifest["head"], candidate_tree_sha256=manifest["tree_sha256"],
                   kit_sha256=sha(regular(ROOT / "pins.json")), clean_tree_sha256=map_hash(expected),
                   case_ids=[c.id for c in selected], states={c.id:"not_run" for c in selected}, positive_controls={},
                   source_kind=manifest.get("source_kind"), archive_sha256=manifest.get("archive_sha256"),
                   profile="release" if opt.release else "test", status="initializing")
    summary_file = output / "run.json"
    write_json(summary_file, summary)
    try:
        with tempfile.TemporaryDirectory(prefix="serial-", dir=opt.work_dir) as private:
            scratch = Path(private)
            tree = scratch / "source"
            make_work(tree, expected, snapshot)
            changes = review_inputs(tree, selected, output)
            selected = [changes[c.id][0] for c in selected]
            records = {c.id: base_record(c, expected, changes[c.id][1], tree) for c in selected}
            history = None
            if opt.suite == "full":
                history = HistoricalStage(tree, expected, selected, output / "historical", target, opt.timeout)
                summary["historical_original_targets"] = history.states
            for rec in records.values():
                save_case(output, rec)
            invoke = env = None
            if opt.action == "run":
                env = cargo_env(target, tree, scratch, opt)
                summary["build_settings"] = {k:env[k] for k in BUILD_SETTINGS}
                summary["rust_toolchain"] = PIN
                write_json(summary_file, summary)
                def invoke(spec, site, pattern, witness, build):
                    return run_command(tree, target, env, spec, site, opt.timeout, opt.release, pattern, witness, build)
                controls_dir = output / "controls"
                controls_dir.mkdir()
                clean = True
                for spec in tests_for(selected):
                    verify_tree(tree, expected)
                    result = invoke(spec, rust_test(tree, spec), None, None, None)
                    verify_tree(tree, expected)
                    write_json(controls_dir / (spec[0] + "--" + spec[1] + ".json"), result)
                    summary["positive_controls"][test_id(spec)] = result["outcome"]
                    print(f"clean {test_id(spec)} {result['outcome']}", flush=True)
                    if spec == M5_EARLY:
                        records["M05"]["baseline_ledger"] = result.get("ledger_readback")
                    write_json(summary_file, summary)
                    if result["outcome"] != "green":
                        clean = False
                        break
                if clean and history:
                    clean = history.controls(env, expected)
                    summary["historical_clean_controls"] = "green" if clean else "blocked"
                if not clean:
                    summary["status"] = "blocked_by_clean_control"
                    summary["exit_code"] = 2
                    for rec in records.values():
                        rec["baseline_outcomes"] = {k:summary["positive_controls"].get(k,"not_run") for k in rec["controls"]}
                        rec["state"] = "not_injected_clean_control_failed"
                        save_case(output, rec)
                        summary["states"][rec["id"]] = rec["state"]
                    return 2
            for case in selected:
                rec = records[case.id]
                rec["baseline_outcomes"] = {k:summary["positive_controls"].get(k, "not_run") for k in rec["controls"]}
                # A directed check and its historical group observe the same single mutation.
                state = execute_case(case, rec, tree, expected, changes[case.id][1], invoke, output, history, env)
                summary["states"][case.id] = state
                write_json(summary_file, summary)
                if state == "restored_control_failed":
                    summary["status"] = "blocked_by_restored_control"
                    summary["exit_code"] = 2
                    return 2
                if invoke:
                    print(f"{case.id} {state}, restored {rec['restored_sha256'][:12]}", flush=True)
            summary["status"] = "observations_ready_for_review" if invoke else "prepared_no_rust"
            if invoke:
                result = assess(output, summary)
                write_json(output / "assessment.json", result, limit=64 << 10)
                summary["additional_failure_count"] = result["additional_failure_count"]
                summary["exit_code"] = result["exit_code"]
            else:
                summary["exit_code"] = int(any(s != "prepared_no_rust" for s in summary["states"].values()))
            return summary["exit_code"]
    except BaseException as exc:
        summary["status"] = "interrupted_or_invalid"
        summary["reason"] = str(exc) if isinstance(exc, Invalid) else type(exc).__name__
        raise
    finally:
        write_json(summary_file, summary)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["prepare", "run"], nargs="?", default="prepare")
    parser.add_argument("--repo", type=Path, help="local product Git repository (default: current directory)")
    parser.add_argument("--ref", default="main", help="local branch, tag or commit (default: main)")
    parser.add_argument("--suite", choices=["exact", "full"], default="full", help="full includes historical release replay")
    parser.add_argument("--work-dir", type=Path, help="caller-owned working directory")
    parser.add_argument("--evidence", type=Path, help="new or empty receipt directory (default: WORK/evidence/timestamp)")
    parser.add_argument("--target-dir", type=Path, help="dedicated target; then CARGO_TARGET_DIR, then WORK/target")
    parser.add_argument("--cargo-home", type=Path, help="dedicated offline Cargo home (default: WORK/cargo-home)")
    parser.add_argument("--only", nargs="+", choices=[c.id for c in CASES])
    parser.add_argument("--release", action="store_true", help="use release for an exact-only run (full always uses release)")
    parser.add_argument("--timeout", type=float, default=3600, help="seconds per Cargo invocation")
    parser.add_argument("--cache-source", help="optionally seed the separate Cargo home from verified local crate archives")
    parser.add_argument("--toolchain-bin", help="already installed Rust 1.88.0 bin directory")
    opt = parser.parse_args()
    require(0 < opt.timeout <= 86400, "invalid per-command timeout")
    repo = (opt.repo or Path.cwd()).resolve()
    default_work = Path.cwd() / "p0b-work"
    if repo in default_work.parents:
        default_work = repo.parent / "p0b-work"
    opt.work_dir = (opt.work_dir or default_work).resolve()
    opt.cargo_home = (opt.cargo_home or opt.work_dir / "cargo-home").resolve()
    opt.release |= opt.suite == "full"
    stamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    output = (opt.evidence or opt.work_dir / "evidence" / (opt.action + "-" + stamp)).resolve()
    target = Path(opt.target_dir or os.environ.get("CARGO_TARGET_DIR") or opt.work_dir / "target").resolve()
    for x,y in ((output,target),(output,opt.cargo_home),(target,opt.cargo_home)):
        require(x != y and x not in y.parents and y not in x.parents, "source evidence, Cargo home and target must be separate")
    protect_git_inputs(repo, opt.work_dir, (output, target, opt.cargo_home))
    opt.work_dir.mkdir(parents=True, exist_ok=True)
    selected = [c for c in CASES if not opt.only or c.id in opt.only]
    require(len(CASES) == len({c.id for c in CASES}) == 17, "invalid mutation catalog")
    pins = verify_kit()
    with (opt.work_dir / ".p0b-run.lock").open("a+b") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise Invalid("another campaign is using this work directory")
        output.mkdir(parents=True, exist_ok=True)
        require(not any(output.iterdir()), "evidence directory must be empty")
        with tempfile.TemporaryDirectory(prefix="original-", dir=opt.work_dir) as tmp:
            snapshot, manifest = archive_candidate(repo, opt.ref, Path(tmp) / "archive")
            expected = expected_files(manifest, pins)
            write_json(output / "candidate-manifest.json", manifest, limit=1<<20)
            print(f"{opt.action} {opt.suite} {manifest['head'][:12]} evidence {output.name}/run.json", flush=True)
            code = run_campaign(opt, selected, output, target, manifest, expected, snapshot)
    print(f"{opt.action}: {len(selected)} selected; candidate {manifest['head'][:12]}; evidence {output.name}/run.json")
    return code


if __name__ == "__main__":
    def interrupted(_signum, _frame):
        raise KeyboardInterrupt
    for event in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(event, interrupted)
    try:
        sys.exit(main())
    except (OSError, ValueError, Invalid) as exc:
        print("Stopped:", str(exc) if isinstance(exc, Invalid) else type(exc).__name__, file=sys.stderr)
        sys.exit(2)
