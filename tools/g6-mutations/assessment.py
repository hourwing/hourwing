"""Score already written P0-B receipts. The CLI reads the originals and prints JSON to stdout."""
import argparse
import json
from pathlib import Path
import re
import sys

from cases import ALTERNATES, CASES, CRATE, RAFT
from historical import (DIRECT, FIXED, FIXED_TEST, MATRIX, RANDOM, RAW_LIMIT, REQUIRED, STEPS,
                        TARGETS, V1_ONLY_SHA, grid, inspect_matrix, matrix_reason)
from kit_common import Invalid, map_hash, regular, require, sha

RED = "expected_assertion_red"
MIXED = "expected_and_other_failures"
M5_OLD_WITNESS = "original second-successor retry returned (3,2,false) instead of (1,1,true)"
CASES_BY_ID = {c.id: c for c in CASES}


def payload(path, limit):
    require(path.is_file() and path.stat().st_size <= limit, "missing or oversized " + path.name)
    return regular(path)


def read(path, limit=64 << 10):
    obj = json.loads(payload(path, limit))
    require(isinstance(obj, dict), "invalid " + path.name)
    return obj


def exact(obs, spec, allowed, rebuild=False):
    outcome = obs["outcome"]
    red = outcome == RED
    require((obs["target"], obs["test"]) == spec and obs["ran_one"] is True and outcome in allowed
            and (obs["exit"], obs["named_result"]) == ((101, "FAILED") if red else (0, "ok"))
            and obs["panic_at_expected_assertion"] is red
            and (not red or bool(obs["matched_excerpt"])) and (not rebuild or obs["rebuilt_expected"] is True),
            "exact result or assertion: " + "::".join(spec))


def m05_readbacks(root, case, rec, clean):
    old = case.controls[0]
    legacy = rec["legacy_mutation"]
    exact(legacy, old, {"green", RED})
    if legacy["outcome"] == RED:
        require(legacy["matched_excerpt"] == M5_OLD_WITNESS, "unknown M05 second-successor assertion")
    exact(rec["legacy_restored_control"], old, {"green"})
    for label, spec, prefix, mutant, restored in (
            ("early", (case.target, case.test), "", rec["mutation"], rec["restored_control"]),
            ("upstream", old, "legacy_", legacy, rec["legacy_restored_control"])):
        obs = read(root / "M05" / (label + ".json"))
        require(obs["test"] == "::".join(spec) and
                (obs["clean_before"], obs["mutant"], obs["clean_after"]) == ("green", mutant["outcome"], "green"),
                "M05 " + label + " independent outcomes")
        for key in ("original_sha256", "mutant_sha256", "restored_sha256"):
            require(obs[key] == rec[key], "M05 " + label + " source hash")
        require(obs["test_sha256"] == obs["test_sha256_readback"] == obs["test_sha256_restored"]
                == rec[prefix+"test_sha256"] == rec[prefix+"test_sha256_after"] == rec[prefix+"test_sha256_restored"],
                "M05 " + label + " test hashes")
        if label == "early":
            ledger = obs["ledger_readback"]
            require(ledger == dict(clean_before=clean["ledger_readback"], mutant=mutant["ledger_readback"],
                                   clean_after=restored["ledger_readback"]), "M05 early ledger receipts disagree")
            scope = ledger["clean_before"]["scope"]
            require(type(scope) is int and scope > 0, "M05 ledger scope")
            for when, row in ledger.items():
                present = when != "mutant"
                require((row["client_tag"], row["scope"], row["tablet"], row["secondary"], row["original_receipt"])
                        == (9, scope, 1, 3, [1, 1]) and row["matching_entries"] == int(present)
                        and row["observed_receipt"] == ([1, 1] if present else None) and row["same_payload"] is present,
                        "M05 early ledger " + when)


def directed(root, case, rec, match, manifest, summary):
    cid = case.id
    require(rec["id"] == cid and summary["states"][cid] == rec["state"] == RED, "directed assertion missing")
    original, mutant = rec["original_sha256"], rec["mutant_sha256"]
    require(match["state"] == "unique" and match["file"] == rec["source"] == case.path
            and original == match["original_sha256"] == manifest["files"][case.path] == rec["restored_sha256"]
            and mutant != original and mutant == match["mutant_sha256"] == rec["before_test_sha256"] == rec["after_test_sha256"]
            and rec["clean_tree_sha256"] == summary["clean_tree_sha256"]
            and rec["mutated_tree_verified_on_readback"] is True and rec["restored_tree_verified"] is True,
            "source, mutation readback or restoration")
    require(rec["test_file"] == CRATE + "tests/" + case.target + ".rs"
            and rec["test_sha256"] == rec["test_sha256_after"] == rec["test_sha256_restored"]
            and match["injection_layout"] == rec["injection_layout"], "test hash or injection layout")
    if rec["test_file"] in manifest["files"]:
        require(rec["test_sha256"] == manifest["files"][rec["test_file"]], "upstream test SHA")
    else:
        require(case.target == "p0b_probes" and map_hash({**manifest["files"], rec["test_file"]: rec["test_sha256"]})
                == summary["clean_tree_sha256"], "probe SHA disagrees with clean tree")
    spec = (case.target, case.test)
    exact(rec["mutation"], spec, {RED}, rebuild=True)
    exact(rec["restored_control"], spec, {"green"}, rebuild=True)
    line = f"panic {Path(rec['test_file']).name}:{rec['assertion_line']}"
    require(line in rec["mutation"]["safe_lines"] and case.witness == rec["mutation"]["matched_excerpt"],
            "directed panic site or witness")
    header = f"{cid}\nsource sha256 {original}\nstate {RED}\n".encode()
    require(payload(root / (cid + ".txt"), 2048).startswith(header), "case excerpt")
    specs = [spec, *case.controls]
    require(set(rec["baseline_outcomes"]) == {"::".join(s) for s in specs}, "clean control names")
    for s in specs:
        key = "::".join(s)
        require(summary["positive_controls"][key] == rec["baseline_outcomes"][key] == "green", "clean control: " + key)
        obs = read(root / "controls" / ("--".join(s) + ".json"))
        exact(obs, s, {"green"})
        if cid == "M05" and s == spec:
            m05_readbacks(root, case, rec, obs)


def suite_receipt(folder, suite, start, count, exact_name, source_sha, cid=None, layout=None, roster=None, extra_names=None):
    label = "seed-" + str(start) if exact_name else suite
    r = read(folder / (label + ".json"))
    results, state = r["results"], r["state"]
    failed = {n for n, v in results.items() if v == "FAILED"}
    hits, others = set(r["expected_assertions"]), set(r["other_failed_tests"])
    counts = [list(results.values()).count(v) for v in ("ok", "FAILED", "ignored")]
    required = (exact_name,) if exact_name else REQUIRED[suite]
    require(r["target"] == suite and r["exact"] == exact_name and r["test_sha256"] == source_sha
            and results and all(results.get(n) in {"ok", "FAILED"} for n in required)
            and sum(counts) == len(results) and (roster is None or set(results) == set(roster))
            and not (hits & others) and (hits | others) == failed and set(r["safe_excerpts"]) == hits
            and r["output_bytes"] > 0 and re.fullmatch(r"[0-9a-f]{64}", r["output_sha256"])
            and (cid is None or r["build_confirmed"] is True), "incomplete target or changed roster")
    require(roster is None or all(roster[n] == "ok" for n in failed), "failed test lacks a green clean control")
    require((state, r["harness_status"], r["exit"]) == (("tests_failed", "tests_failed", 101) if failed else ("green", "green", 0))
            and (cid is not None or not failed), "target execution: " + str(state))
    totals = r["summary"]
    require(len(totals) == 1 and len(totals[0]) == 6
            and totals[0][:5] == ["FAILED" if failed else "ok", *counts, 0]
            and (set(results) == {exact_name} if exact_name else totals[0][5] == 0), "incomplete libtest summary")
    if extra_names is not None and not exact_name:
        protected = {RANDOM, FIXED_TEST} if suite == MATRIX else set()
        if suite == RAFT and cid in DIRECT:
            protected.add(DIRECT[cid][0])
        extra_names.extend(suite + "::" + n for n in others - protected)
    permitted = set()
    require(suite == MATRIX or r["matrix"] is None, "unexpected matrix receipt")
    if suite == MATRIX:
        raw = payload(folder / (label + ".raw.json"), RAW_LIMIT)
        verified = inspect_matrix(raw, start, count, source_sha == V1_ONLY_SHA, cid, layout)
        m = r["matrix"]
        require(m["state"] == "valid" and m["file"] == label + ".raw.json" and m["sha256"] == sha(raw)
                and m["bytes"] == len(raw) and all(m[k] == v for k,v in verified.items()), "matrix receipt mismatch")
        nfail = m["violations"] + m["harness_errors"]
        require((RANDOM in failed) == bool(nfail) and m["other_seed_failures"] == 0, "unknown matrix failure")
        if RANDOM in failed:
            require(m["matched_count"] > 0 and RANDOM in hits and r["safe_excerpts"][RANDOM].strip()
                    == f"{m['violations']} invariant violations and {m['harness_errors']} harness errors over {count} seeds",
                    "unknown random-matrix assertion")
            permitted.add(RANDOM)
        if FIXED_TEST in failed:
            reason = matrix_reason(cid, layout)
            require(reason and FIXED_TEST in hits and re.fullmatch(r"seed (?:57|144|182): (?:"+reason+")",
                    r["safe_excerpts"][FIXED_TEST].strip()), "unknown fixed-regression assertion")
            permitted.add(FIXED_TEST)
    elif suite == RAFT and cid in DIRECT:
        name, _, signature = DIRECT[cid]
        if name in failed:
            require(name in hits and re.fullmatch(signature, r["safe_excerpts"][name], re.S), "unknown designated Raft assertion")
            permitted.add(name)
    require(hits == permitted and all(r["panic_lines"].get(n, 0) > 0 for n in hits), "unknown assertion attribution")
    return r


def historical(root, case, rec, manifest, summary, item, rosters):
    cid = case.id
    directory = root / "historical"
    folder = directory / cid
    stage, plan = read(folder/"stage.json"), read(directory/"plan.json")
    require(summary["historical_clean_controls"] == "green" and plan["targets"] == list(TARGETS)
            and plan["fixed"] == list(FIXED) and plan["release"] is True and plan["profile"] == "v1"
            and (plan["matrix_start"], plan["seeds_by_case"][cid], plan["steps"]) == (0, grid(cid), STEPS),
            "historical plan or clean controls")
    require(stage["case"] == cid and stage["injection_layout"] == rec["injection_layout"]
            and stage["original_sha256"] == stage["restored_sha256"] == rec["restored_sha256"]
            and stage["mutant_sha256"] == stage["readback_sha256"] == rec["mutant_sha256"]
            and stage["rebuilt"] is True, "historical restoration or rebuild")
    primary = (RAFT, DIRECT[cid][0]) if cid in DIRECT else (MATRIX, RANDOM)
    detector = "historically_survived" if cid == "M05" else "::".join(primary)
    item["reference_detector"] = detector
    jobs = [(s, 0, grid(cid), None) for s in TARGETS] + [(MATRIX, seed, 1, RANDOM) for seed in FIXED]
    groups = {"original_targets": [], "supplementary_fixed": []}
    reference_hit = False
    for suite, start, count, exact_name in jobs:
        group, key = ("supplementary_fixed", str(start)) if exact_name else ("original_targets", suite)
        clean_dir = directory / ("clean-fixed" if exact_name else "clean-" + str(count))
        digest = manifest["files"][CRATE + "tests/" + suite + ".rs"]
        require(digest == plan["test_files_sha256"][suite], "historical test SHA")
        cache_key = (clean_dir, suite, start)
        try:
            if cache_key not in rosters:
                rosters[cache_key] = suite_receipt(clean_dir, suite, start, count, exact_name, digest)["results"]
            r = suite_receipt(folder, suite, start, count, exact_name, digest, cid, rec["injection_layout"],
                              rosters[cache_key], item["additional_failures"])
            require(r["state"] == stage[group][key], "stage and target disagree")
        except BAD as exc:
            item["errors"].append(key + ": " + error(exc))
            continue
        groups[group].append(r)
        if not exact_name and suite == primary[0]:
            reference_hit = primary[1] in r["expected_assertions"]
    originals, fixed = groups["original_targets"], groups["supplementary_fixed"]
    if len(originals) != len(TARGETS) or len(fixed) != len(FIXED):
        return  # Each rejected or missing target has its own error above.
    require(set(stage["original_targets"]) == set(TARGETS) and set(stage["supplementary_fixed"]) == set(map(str, FIXED)),
            "incomplete historical groups")
    if cid == "M05":
        reference_hit = all(r["state"] == "green" for r in originals)
    require(stage["reference_detector"] == detector and stage["reference_observed"] is True
            and rec["historical_reference_observed"] is True and reference_hit, "designated historical detector: " + detector)
    old_state = "green" if cid == "M05" else MIXED if item["additional_failures"] else RED
    fixed_state = RED if any(r["expected_assertions"] for r in fixed) else "green"
    require(stage["state"] == rec["historical_original_targets"] == summary["historical_original_targets"][cid] == old_state
            and stage["fixed_state"] == rec["supplementary_fixed_replays"] == fixed_state, "historical outcomes disagree")


def error(exc):
    return str(exc) if isinstance(exc, Invalid) else "incomplete receipt (" + type(exc).__name__ + ")"


BAD = (Invalid, OSError, KeyError, TypeError, AttributeError, ValueError, IndexError)


def assess(root, summary):
    out = dict(candidate=summary.get("candidate_head"), producer_kit_sha256=summary.get("kit_sha256"),
               errors=[], cases={}, additional_failure_count=0, exit_code=1)
    try:
        ids = summary["case_ids"]
        matches, manifest = read(root/"rematch.json"), read(root/"candidate-manifest.json", 1 << 20)
        require(ids and len(ids) == len(set(ids)) and set(ids) == set(matches) == set(summary["states"])
                and set(ids) <= CASES_BY_ID.keys(), "missing or unknown case IDs")
        require(manifest["head"] == out["candidate"] and map_hash(manifest["files"]) == manifest["tree_sha256"]
                == summary["candidate_tree_sha256"], "candidate manifest")
        require(summary["mode"] == "run" and summary["suite"] in {"exact", "full"}, "requires executed campaign")
        if summary["status"] != "observations_ready_for_review":
            out["errors"].append("campaign incomplete: " + str(summary["status"]))
        rosters = {}
        for cid in ids:
            item = dict(errors=[], additional_failures=[])
            out["cases"][cid] = item
            try:
                rec = read(root/(cid+".json"))
                case = CASES_BY_ID[cid]
                choices = {c.layout:c for c in (case, *ALTERNATES.get(cid, ()))}
                item["directed"] = rec["state"]
                if cid == "M05":
                    item["second_successor"] = rec.get("legacy_mutation", {}).get("outcome", "not_run")
                try:
                    directed(root, choices[rec["injection_layout"]], rec, matches[cid], manifest, summary)
                except BAD as exc:
                    item["errors"].append(error(exc))
                if summary["suite"] == "full" and cid.startswith("M"):
                    item["historical"] = rec.get("historical_original_targets", "not_run")
                    historical(root, case, rec, manifest, summary, item, rosters)
            except BAD as exc:
                item["errors"].append(error(exc))
            item["additional_failures"].sort()
            item["additional_failure_count"] = len(item["additional_failures"])
            out["additional_failure_count"] += item["additional_failure_count"]
        out["exit_code"] = int(bool(out["errors"]) or any(item["errors"] for item in out["cases"].values()))
    except BAD as exc:
        out["errors"].append(error(exc))
    return out


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("evidence", type=Path)
    root = parser.parse_args().evidence.resolve()
    try:
        summary = read(root/"run.json")
        result = assess(root, summary)
        result["producer_exit_code"] = summary.get("exit_code")
        if type(result["producer_exit_code"]) is not int:
            result["errors"].append("producer has not recorded a final exit code")
            result["exit_code"] = 1
        if read(root/"run.json") != summary:
            result["errors"].append("campaign changed during readback")
            result["exit_code"] = 1
    except BAD as exc:
        result = {"exit_code": 1, "errors": [error(exc)]}
    print(json.dumps(result, indent=2, sort_keys=True))
    return result["exit_code"]


if __name__ == "__main__":
    sys.exit(main())
