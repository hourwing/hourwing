"""Replay eight fixed engine and HTTP properties in an isolated local Git archive."""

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

BASELINE = "fd32152a4a7da041cbce3567006c339b41f4c37e"
CASES = {
    "W8": ("hourwing-engine", ["--lib"], "wal::tests::reopen_checks_lsn_and_segment_number_boundaries", ["LSN space exhausted"]),
    "S7": ("hourwing-engine", ["--lib"], "appendvec::tests::arena_roundtrip", ["b.len() < MAX_ITEM"]),
    "S8": ("hourwing-engine", ["--lib"], "store::tests::store_rejects_zero_thresholds_before_creating_files_and_accepts_one", ["Invalid"]),
    "H3": ("hourwing", ["--bin", "hourwing"], "http::write_admission_tests::one_grant_completes_one_whole_request_and_release_serves_the_next", ["the first request should own all seven credits"]),
    "H4": ("hourwing", ["--lib"], "decode_tests::cumulative_request_row_count_accepts_the_last_slot", ["too many samples in one request"]),
    "H6": ("hourwing", ["--bin", "hourwing"], "http::connection_policy_tests::write_deadline_and_connection_slot_boundaries", ["Elapsed"]),
    "H9": ("hourwing", ["--bin", "hourwing"], "http::connection_reap_tests::one_accept_turn_reaps_all_finished_tasks_and_keeps_the_live_one", ["both finished tasks must be counted", "left: 1", "right: 2"]),
    "H10": ("hourwing", ["--bin", "hourwing"], "http::tests::export_nonfinite_values_have_exact_json_tokens", ["[null]", "-Infinity"]),
}
HTTP = "crates/hourwing/src/http.rs"
PANIC_SITES = {
    "W8": ("crates/hourwing-engine/src/wal/tests.rs", "let (wal, frames) = result.unwrap();"),
    "S7": ("crates/hourwing-engine/src/appendvec.rs", "assert!(b.len() < MAX_ITEM);"),
    "S8": ("crates/hourwing-engine/src/store/tests.rs", "let store = result.unwrap();"),
    "H3": (HTTP, 'panic!("the first request should own all seven credits");'),
    "H4": ("crates/hourwing/src/lib.rs", "let full = count_request_rows(almost_full, 1).unwrap();"),
    "H6": (HTTP, "assert_eq!(write_body_timeout(ready_in_time).await.unwrap(), 42);"),
    "H9": (HTTP, 'assert_eq!(reaped, 2, "both finished tasks must be counted");'),
    "H10": (HTTP, 'assert_eq!(text, format!("[{token}]"));'),
}
EXTRA = [
    ("hourwing-engine", ["--doc"], None, ["compile fail"]),
    ("hourwing-remote", ["--lib"], "v2::tests::label_and_value_limits_include_all_repeated_fields", []),
    ("hourwing-remote", ["--lib"], "tests::rw1_series_limit_accepts_exactly_one_label_and_one_sample", []),
    ("hourwing", ["--bin", "hourwing"], "http::tests::json_helpers", []),
]


def require(value, message):
    if not value:
        raise ValueError(message)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def changes(archive, file, *, check=False, reverse=False):
    cmd = ["git", "apply"]
    if check:
        cmd.append("--check")
    if reverse:
        cmd.append("--reverse")
    subprocess.run([*cmd, str(file)], cwd=archive, check=True)


def test(root, prefix, env, spec, stage, log_path, panic=None):
    crate, target, name, reason = spec
    cmd = [*prefix, "test", "--locked", "--offline", "-j", "1", "-p", crate, *target]
    if name:
        cmd.extend([name, "--", "--exact", "--test-threads=1"])
    with log_path.open("xb") as log:
        code = subprocess.run(cmd, cwd=root / "engine", env=env, stdout=log, stderr=subprocess.STDOUT).returncode
    data = log_path.read_bytes()
    output = data.decode(errors="replace")
    if name:
        path, line = panic or ("", None)
        case = dict(test=name, test_file=path, reason=reason)
        verdict = shared.assess(code, output, [case], line)
        require(verdict == ("预期红" if stage == "changed" else "通过"), f"{log_path.name}: {verdict}")
    else:
        require(code == 0 and "test result: ok." in output, log_path.name)
        require(all(text in output for text in reason), f"{log_path.name}: missing doctest")
    return {"stage": stage, "args": cmd, "exit": code, "test": name, "log_sha256": sha(data),
            "summary": re.findall(r"^test result: .*", output, re.M), "expected_diagnostic": reason if stage == "changed" else []}


def run(repo, ref, source, evidence, selected, prepare):
    evidence.mkdir(parents=True, exist_ok=False)
    with tempfile.TemporaryDirectory(dir=candidate.temp_parent()) as work:
        archive = Path(work)
        root, commit = candidate.materialize(archive, repo, ref, source)
        digest = candidate.fingerprint(root)
        fixture = HERE / "fixed-tests.patch"
        installed = subprocess.run(["git", "apply", "--reverse", "--check", str(fixture)],
                                   cwd=archive, capture_output=True).returncode == 0
        if not installed:
            changes(archive, fixture, check=True)
            changes(archive, fixture)
        pins = json.loads((HERE / "fixed-inputs.json").read_bytes())
        actual = {p: sha((archive / p).read_bytes()) for p in pins}
        if commit == BASELINE:
            require(actual == pins, "historical baseline or test fixture differs")
        prepared = candidate.fingerprint(root)
        if not prepare:
            prefix, env = shared.offline_env(archive, root)
        receipt = {"commit": commit, "positive_files": actual, "fixture_sha256": sha(fixture.read_bytes()),
                   "source_sha256": digest, "prepared_sha256": prepared,
                   "fixtures_installed_in_copy": not installed, "cases": {}, "extra": [],
                   "negative_inputs": {}, "mode": "prepare" if prepare else "run", "complete": False}
        out = evidence / "receipt.json"
        print(out, flush=True)
        def save():
            out.write_text(json.dumps(receipt, indent=2) + "\n")
        save()
        try:
            for ident in selected:
                case = CASES[ident]
                patch = HERE / (ident + ".patch")
                touched = re.findall(r"^\+\+\+ b/(.+)$", patch.read_text(), re.M)
                originals = {p: (archive / p).read_bytes() for p in touched}
                require(originals, ident + ": empty patch")
                changes(archive, patch, check=True)
                receipt["negative_inputs"][ident] = sha(patch.read_bytes())
                rows = receipt["cases"][ident] = []
                if not prepare:
                    rows.append(test(archive, prefix, env, case, "clean", evidence / (ident + "-clean.log")))
                changes(archive, patch)
                try:
                    path, anchor = PANIC_SITES[ident]
                    changed_source = (root / path).read_text()
                    require(changed_source.count(anchor) == 1, ident + ": ambiguous panic anchor")
                    line = changed_source.count("\n", 0, changed_source.index(anchor)) + 1
                    receipt.setdefault("expected_panic", {})[ident] = [path, line]
                    if not prepare:
                        rows.append(test(archive, prefix, env, case, "changed", evidence / (ident + "-changed.log"), (path, line)))
                finally:
                    changes(archive, patch, reverse=True)
                    require(all((archive / p).read_bytes() == b for p, b in originals.items()), ident + ": restore failed")
                if not prepare:
                    rows.append(test(archive, prefix, env, case, "restored", evidence / (ident + "-restored.log")))
                save()
                print(ident, "prepared" if prepare else "clean/red/restored", flush=True)
            if not prepare:
                for i, spec in enumerate(EXTRA):
                    receipt["extra"].append(test(archive, prefix, env, spec, "clean", evidence / f"extra-{i}.log"))
            require(candidate.fingerprint(root) == prepared, "restored engine differs")
            receipt["complete"] = True
        finally:
            save()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    inputs = parser.add_mutually_exclusive_group()
    inputs.add_argument("--repo", type=Path)
    inputs.add_argument("--source", type=Path)
    parser.add_argument("--ref")
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--prepare", action="store_true")
    parser.add_argument("--only", nargs="+", choices=CASES)
    args = parser.parse_args()
    require(not (args.ref and args.source), "--source and --ref select different inputs")
    run(args.repo or Path.cwd(), args.ref, args.source, args.evidence.resolve(), args.only or CASES, args.prepare)
