"""Release replay of the three unfiltered G6 targets, plus independent fixed-seed readbacks."""
import hashlib
import json
import re
from pathlib import Path
import tempfile

from cases import CASES, CRATE, RAFT
from kit_common import Invalid, atomic, cargo_argv, collect, regular, require, sha, verify_tree, write_json
from source_edits import occurrences, rust_test, tokens

MATRIX = "g6_seed_matrix"
HTTP = "distributed_http_and_pushdown"
TARGETS = (MATRIX, RAFT, HTTP)
RANDOM = "g6_three_node_seeded_fault_matrix"
FIXED_TEST = "g6_rejoined_member_is_not_a_retained_donor"
FIXED = (57, 144, 182)
STEPS = 20
RAW_LIMIT = 8 << 20
V1_ONLY_SHA = "5955d619007503e9a874bb5157c32327542e9d0bd73f2bd17ecdc253b7415006"
CASES_BY_ID = {c.id: c for c in CASES}
FIVE_STEP = "test_d5_five_step_whole_tablet_learner_migration_primary_and_secondary"
REQUIRED = {
    MATRIX: (RANDOM, FIXED_TEST),
    RAFT: ("test_openraft_bootstrap_snapshot_install_and_d1_zero_raft_write_steady_state",
           CASES_BY_ID["M08"].test, "test_three_node_crashfs_multitenant_shuffle_sharding_and_t_switch_promotion",
           FIVE_STEP, CASES_BY_ID["M02"].test, "test_openraft_control_plane_safe_inside_tokio_async_caller_context",
           "test_multi_seed_disk_cluster_fault_and_migration_matrix"),
    HTTP: ("multi_tenant_3_channel_isolation_across_32_tablets_on_3_nodes",
           "rf2_dual_disk_persistence_across_close_and_reopen_with_rw1_rw2_and_compaction",
           "distributed_pushdown_bit_equivalence_across_32_tablets_and_automatic_m4_fallback",
           "fail_closed_503_on_unrecovered_coverage_gap_with_tenant_redaction"),
}
REASONS = {
    "M01": r"invariant violation at step \d+ \(\w+\): Inv2DualDiskDurabilityZeroLoss: active member NodeId\(\d+\) of TabletId\(\d+\) is also a retained donor",
    "M04": r"harness error at step \d+ \(\w+\): control-plane error: invalid control plane mutation: new_epoch (\d+) must exceed allocated_epoch \1",
    "M06": r"invariant violation at step \d+ \(crash_failover\): Inv2DualDiskDurabilityZeroLoss: committed \(TabletId\(\d+\), seq=\d+\) lost from all online nodes!",
    "M07": r"invariant violation at step \d+ \(\w+\): Inv8CommittedOnlyVisibility: NodeId\(\d+\) TabletId\(\d+\) in role (?:RetainedSource|FencedIsolate) exposed 1 series on public ReadView",
}
DISK_REFUSAL = r"harness error at step \d+ \(\w+\): storage/contract error: invalid argument: disk coverage does not certify the current tablet history"


def matrix_reason(case_id, layout):
    if case_id == "M06" and layout == "verified_disk_coverage":
        return DISK_REFUSAL
    return REASONS.get(case_id)


DIRECT = {key: (CASES_BY_ID[key].test, CASES_BY_ID[key].assertion, CASES_BY_ID[key].signature) for key in ("M02", "M08")}
DIRECT["M03"] = (FIVE_STEP, "assert!(\n        harness\n            .migration_step5_verify_coverage_and_reclaim_source(&s_sec, false)",
                 r"Inv7 barrier must block Step 5 physical deletion until new active pair confirms dual coverage")


class SuiteOutput:
    """Serial libtest pretty + nocapture may put the first diagnostic on the test-name line."""
    def __init__(self, suite):
        self.suite = suite
        self.runs, self.totals, self.results, self.panics = [], [], {}, {}
        self.active = self.body_for = None
        self.invalid = self.compile_error = self.rebuilt = False
        self.size, self.digest = 0, hashlib.sha256()

    def consume(self, raw):
        line = raw.decode("utf-8", "replace").rstrip("\r\n")
        if line.startswith("{"):
            try:
                rec = json.loads(line)
            except ValueError:
                rec = {}
            if isinstance(rec, dict) and rec.get("reason"):
                if rec["reason"] == "compiler-artifact" and rec.get("fresh") is False and rec["target"]["name"] == "hourwing_cluster":
                    self.rebuilt = True
                if rec["reason"] == "compiler-message" and rec["message"]["level"] == "error":
                    self.compile_error = True
                return
        if line.startswith("error: could not compile"):
            self.compile_error = True
        if match := re.fullmatch(r"running (\d+) tests?", line):
            self.runs.append(int(match[1]))
            return
        if m := re.fullmatch(r"test result: (ok|FAILED)\. (\d+) passed; (\d+) failed; (\d+) ignored; (\d+) measured; (\d+) filtered out; finished in .+", line):
            self.totals.append((m[1], *map(int, m.groups()[1:])))
            return
        if m := re.fullmatch(r"test ([\w:]+) \.\.\. ?(.*)", line):
            self.invalid |= self.active is not None or m[1] in self.results
            self.active, self.body_for, line = m[1], None, m[2]
        if self.active is not None and (line in {"ok", "FAILED", "ignored"} or line.startswith("ignored, ")):
            self.results[self.active] = line.split(",")[0]
            self.active = self.body_for = None
            return
        if m := re.fullmatch(r"thread '([^']+)'(?: \(\d+\))? panicked at (.+):(\d+):(\d+):", line):
            self.body_for = None
            if m[1] == self.active:
                item = self.panics.setdefault(m[1], {"count": 0, "line": 0, "body": ""})
                item["count"] += 1
                rel = CRATE.removeprefix("engine/") + "tests/" + self.suite + ".rs"
                file = m[2].replace("\\", "/")
                item["line"] = int(m[3]) if file == rel or file.endswith("/" + rel) else 0
                item["body"] = ""
                self.body_for = m[1]
            return
        if line.startswith("note:") or line in {"failures:", "stack backtrace:"}:
            self.body_for = None
        if self.body_for:
            p = self.panics[self.body_for]
            p["body"] = (p["body"] + line + "\n")[:8192]

    def status(self, rc, timeout, exact, roster):
        if timeout or self.compile_error:
            return "timeout" if timeout else "compile_error"
        n = len(self.results)
        if self.invalid or self.active or not n or self.runs != [n] or len(self.totals) != 1:
            return "incomplete"
        state, yes, no, ignored, measured, filtered = self.totals[0]
        counts = [list(self.results.values()).count(s) for s in ("ok", "FAILED", "ignored")]
        if [yes, no, ignored] != counts or measured or (not exact and filtered) or (exact and self.results.keys() != {exact}):
            return "incomplete"
        if roster is not None and set(roster) != self.results.keys():
            return "test_roster_changed"
        required = (exact,) if exact else REQUIRED[self.suite]
        if any(self.results.get(k) not in {"ok", "FAILED"} for k in required):
            return "missing_required_test"
        if (rc, state) != ((101, "FAILED") if no else (0, "ok")):
            return "unexpected_exit"
        return "tests_failed" if no else "green"

    def at(self, name, line, signature):
        p = self.panics.get(name, {})
        return bool(self.results.get(name) == "FAILED" and p.get("count") == 1 and p.get("line") == line
                    and re.search(signature, p["body"], re.S))


def inspect_matrix(raw, start, count, legacy, case_id, layout=None):
    data = json.loads(raw)
    require(isinstance(data, dict), "matrix JSON must be an object")
    for k, v in (("gate", "M1-G6"), ("criterion", "G6-3"), ("seed_start", start), ("seeds", count), ("steps_per_seed", STEPS)):
        require(type(data.get(k)) == type(v) and data[k] == v, "wrong matrix field: " + k)
    require(data.get("profile", "v1" if legacy else None) == "v1", "matrix profile mismatch")
    def natural(x):
        return type(x) is int and x >= 0
    v, h, rows = data.get("invariant_violations"), data.get("harness_errors"), data.get("failures")
    require(natural(v) and natural(h) and isinstance(rows, list) and len(rows) == v+h <= count,
            "inconsistent matrix failure counts")
    require(data.get("passed") is (not rows), "matrix pass flag disagrees with failures")
    ops = data.get("ops")
    require(isinstance(ops, dict) and all(natural(x) for x in ops.values()), "invalid matrix operation counts")
    total = sum(ops.values())
    require(total <= count * STEPS and (rows or total == count * STEPS), "matrix step count mismatch")
    seen, matched, harness = set(), [], 0
    reason = matrix_reason(case_id, layout)
    original_reason = REASONS.get(case_id)
    original_hits = 0
    example = None
    for row in rows:
        require(isinstance(row, dict), "invalid matrix row")
        seed, failure = row.get("seed"), row.get("failure")
        require(natural(seed) and start <= seed < start+count and seed not in seen and isinstance(failure, str),
                "invalid matrix seed or failure")
        seen.add(seed)
        if failure.startswith("harness error at step "):
            harness += 1
        else:
            require(failure.startswith(("readback mismatch:", "invariant violation at step ")), "unknown failure class")
        if reason and re.fullmatch(reason, failure):
            matched.append(seed)
            if example is None:
                example = {"seed": seed, "failure": failure[:256]}
        if original_reason and re.fullmatch(original_reason, failure):
            original_hits += 1
    require(harness == h, "matrix failure class disagrees with totals")
    return dict(seed_start=start, seeds=count, steps=STEPS, profile="v1", implicit_v1=legacy,
                violations=v, harness_errors=h, operations=total, matched_count=len(matched),
                matched_seed_excerpt=matched[:8], first_matched=example, original_reason_matches=original_hits,
                other_seed_failures=len(rows)-len(matched))


def receipt(path, dest, start, count, legacy, case_id, layout):
    if not path.is_file() or path.is_symlink():
        return {"state": "missing"}
    size = path.stat().st_size
    if size > RAW_LIMIT:
        return {"state": "oversize", "bytes": size}
    raw = regular(path)
    atomic(dest, raw)  # keep producer bytes, including whitespace, even if validation fails
    result = dict(file=dest.name, sha256=sha(raw), bytes=size)
    try:
        result.update(inspect_matrix(raw, start, count, legacy, case_id, layout), state="valid")
    except (ValueError, TypeError, RecursionError, Invalid) as exc:
        result.update(state="invalid", reason=str(exc) if isinstance(exc, Invalid) else "malformed JSON")
    return result


def grid(case_id):
    return 1000 if case_id == "M05" else 64


class HistoricalStage:
    def __init__(self, tree, expected, cases, directory, target, timeout):
        self.tree, self.directory, self.target, self.timeout = tree, directory, target, timeout
        self.cases = [c for c in cases if c.id.startswith("M")]
        self.layouts = {c.id: c.layout for c in self.cases}
        self.rosters, self.states = {}, {}
        directory.mkdir()
        self.files = {suite: CRATE + "tests/" + suite + ".rs" for suite in TARGETS}
        self.hashes = {k: expected[v] for k,v in self.files.items()}
        self.legacy = self.hashes[MATRIX] == V1_ONLY_SHA
        rust_test(tree, (MATRIX, FIXED_TEST), "for seed in [57, 144, 182]")
        rust_test(tree, (MATRIX, FIXED_TEST), "run.run(20)")
        if not self.legacy:
            matrix = regular(tree / self.files[MATRIX]).decode()
            words = [t for t, _, _ in tokens(matrix)]
            selector = 'match std::env::var("HOURWING_G6_PROFILE").ok().as_deref() { Some("v1") => Profile::V1'
            require(len(occurrences(words, [t for t, _, _ in tokens(selector)])) == 1,
                    "cannot identify v1 schedule in archived matrix")
            rust_test(tree, (MATRIX, RANDOM), "let profile = Profile::from_env();")
            rust_test(tree, (MATRIX, RANDOM), "SeedRun::new(seed, profile)")
            rust_test(tree, (MATRIX, FIXED_TEST), "SeedRun::new(seed, Profile::V1)")
        self.matrix_line = rust_test(tree, (MATRIX, RANDOM), "assert!(failures.is_empty(),")[1]
        self.fixed_line = rust_test(tree, (MATRIX, FIXED_TEST), 'panic!("seed {seed}: {failure}")')[1]
        self.direct_lines = {}
        for c in self.cases:
            if c.id in DIRECT:
                name, anchor, _ = DIRECT[c.id]
                self.direct_lines[c.id] = rust_test(tree, (RAFT, name), anchor)[1]
        for suite, names in REQUIRED.items():
            for name in names:
                rust_test(tree, (suite, name))
        plan = dict(targets=list(TARGETS), release=True, profile="v1", matrix_start=0, steps=STEPS,
                    seeds_by_case={c.id:grid(c.id) for c in self.cases}, fixed=list(FIXED),
                    fixed_original=FIXED_TEST, additional_single_seed_test=RANDOM, test_files_sha256=self.hashes,
                    invocation="one unfiltered cargo test --release --no-fail-fast --test TARGET -- --nocapture --test-threads=1 per target")
        write_json(directory / "plan.json", plan)
        for c in self.cases:
            folder = directory / c.id
            folder.mkdir()
            rec = dict(case=c.id, state="not_run", injection_layout=c.layout, original_sha256=expected[c.path],
                       original_targets={s:"not_run" for s in TARGETS}, supplementary_fixed={s:"not_run" for s in FIXED})
            write_json(folder / "stage.json", rec)
            self.states[c.id] = "not_run"

    def command(self, env, folder, suite, start, count, case_id, exact=None):
        label = "seed-" + str(start) if exact else suite
        roster = [exact] if exact else self.rosters.get(suite)
        cmd = cargo_argv(env["P0B_CARGO"], self.target, suite, True, exact=exact, nocapture=True)
        args = dict(env, HOURWING_G6_PROFILE="v1", HOURWING_G6_SEED_START=str(start),
                    HOURWING_G6_SEEDS=str(count), HOURWING_G6_STEPS=str(STEPS), HOURWING_G6_STOP_ON_FAILURE="0")
        out = SuiteOutput(suite)
        with tempfile.TemporaryDirectory(prefix="matrix-", dir=env["TMPDIR"]) as tmp:
            fresh = Path(tmp) / "matrix.json"
            if suite == MATRIX:
                args["HOURWING_G6_RECEIPT"] = str(fresh)
            rc, timed_out, seconds = collect(cmd, self.tree / "engine", args, self.timeout, out)
            harness_status = status = out.status(rc, timed_out, exact, roster)
            layout = self.layouts.get(case_id)
            raw = receipt(fresh, folder / (label + ".raw.json"), start, count, self.legacy, case_id, layout) if suite == MATRIX else None

        matches, excerpts = [], {}
        if raw and status in {"green", "tests_failed"}:
            if raw["state"] != "valid":
                status = "matrix_receipt_" + raw["state"]
            elif (out.results.get(RANDOM) == "ok") != (raw["violations"] + raw["harness_errors"] == 0):
                status = "matrix_result_disagrees"
        if status in {"green", "tests_failed"}:
            if suite == MATRIX:
                pattern = rf'^{raw["violations"]} invariant violations and {raw["harness_errors"]} harness errors over {count} seeds\s*$'
                if raw["matched_count"] and out.at(RANDOM, self.matrix_line, pattern):
                    matches.append(RANDOM)
                    excerpts[RANDOM] = out.panics[RANDOM]["body"].strip()[:320]
                reason = matrix_reason(case_id, layout)
                if not exact and reason and out.at(FIXED_TEST, self.fixed_line,
                        r"^seed (?:57|144|182): " + "(?:" + reason + r")\s*$"):
                    matches.append(FIXED_TEST)
                    excerpts[FIXED_TEST] = out.panics[FIXED_TEST]["body"].strip()[:320]
            if suite == RAFT and case_id in DIRECT:
                name, _, signature = DIRECT[case_id]
                if out.at(name, self.direct_lines[case_id], signature):
                    matches.append(name)
                    excerpts[name] = re.search(signature, out.panics[name]["body"], re.S)[0][:320]
        failed = [k for k,v in out.results.items() if v=="FAILED"]
        report = dict(target=suite, exact=exact, exit=rc, state=status, harness_status=harness_status, runtime_s=seconds, test_sha256=self.hashes[suite],
                      results=out.results, summary=out.totals, expected_assertions=matches, safe_excerpts=excerpts,
                      other_failed_tests=[k for k in failed if k not in matches], matrix=raw, rebuilt=out.rebuilt,
                      panic_lines={k:v["line"] for k,v in out.panics.items() if k in failed},
                      output_sha256=out.digest.hexdigest(), output_bytes=out.size)
        write_json(folder / (label + ".json"), report, limit=64 << 10)
        print(f"historical {folder.name}/{label} {status}", flush=True)
        return report

    def controls(self, env, expected):
        for count in sorted({grid(c.id) for c in self.cases}):
            folder = self.directory / ("clean-" + str(count))
            folder.mkdir()
            for suite in TARGETS:
                verify_tree(self.tree, expected)
                result = self.command(env, folder, suite, 0, count, None)
                verify_tree(self.tree, expected)
                if result["state"] != "green":
                    return False
                self.rosters[suite] = list(result["results"])
        if self.cases:
            folder = self.directory / "clean-fixed"
            folder.mkdir()
            for seed in FIXED:
                verify_tree(self.tree, expected)
                result = self.command(env, folder, MATRIX, seed, 1, None, RANDOM)
                verify_tree(self.tree, expected)
                if result["state"] != "green":
                    return False
        return True

    def variant(self, c, record, changed, env):
        folder = self.directory / c.id
        jobs = [(s, 0, grid(c.id), None) for s in TARGETS] + [(MATRIX, s, 1, RANDOM) for s in FIXED]
        reports = []
        stage = dict(case=c.id, injection_layout=c.layout, state="running",
                     original_targets={s:"not_run" for s in TARGETS}, supplementary_fixed={str(s):"not_run" for s in FIXED},
                     original_sha256=record["original_sha256"], mutant_sha256=record["mutant_sha256"])
        write_json(folder / "stage.json", stage)
        built = bool(record["mutation"]["rebuilt_expected"])
        for suite,start,count,exact in jobs:
            verify_tree(self.tree, changed)
            result = self.command(env, folder, suite, start, count, c.id, exact)
            verify_tree(self.tree, changed)
            built |= result["rebuilt"]
            result["build_confirmed"] = built
            label = f"seed-{start}" if exact else suite
            write_json(folder / (label + ".json"), result, limit=64 << 10)
            reports.append(result)
            group, label = ("supplementary_fixed", str(start)) if exact else ("original_targets", suite)
            stage[group][label] = result["state"]
            write_json(folder / "stage.json", stage)
        def verdict(rs):
            if any(not r["build_confirmed"] or r["state"] not in {"green","tests_failed"} for r in rs):
                return "incomplete"
            hit = any(r["expected_assertions"] for r in rs)
            other = any(r["other_failed_tests"] or (r["matrix"] and r["matrix"]["other_seed_failures"]) for r in rs)
            if hit:
                return "expected_and_other_failures" if other else "expected_assertion_red"
            return "unattributed_failure" if other else "green"
        originals = reports[:len(TARGETS)]
        primary_target, primary_test = (RAFT, DIRECT[c.id][0]) if c.id in DIRECT else (MATRIX, RANDOM)
        primary = next(r for r in originals if r["target"] == primary_target)
        primary_hit = bool(primary["build_confirmed"] and primary_test in primary["expected_assertions"])
        if c.id == "M05":
            expected = "historically_survived"
            agrees = all(r["build_confirmed"] and r["state"] == "green" for r in originals)
        else:
            expected = f"{primary_target}::{primary_test}"
            agrees = primary_hit
        stage.update(reference_detector=expected, reference_observed=agrees,
                     state=verdict(originals), fixed_state=verdict(reports[len(TARGETS):]),
                     rebuilt=bool(built), readback_sha256=sha(regular(self.tree/c.path)))
        if c.id == "M06":
            stage["expected_matrix_failure"] = ("physical_coverage_refusal" if c.layout == "verified_disk_coverage"
                                                else "reviewed_inv2_loss")
            matrix = primary["matrix"] or {}
            stage["original_inv2_rows"] = matrix.get("original_reason_matches")
        self.states[c.id] = stage["state"]
        write_json(folder / "stage.json", stage)
        return stage

    def restored(self, c, record, original):
        p = self.directory / c.id / "stage.json"
        stage = json.loads(p.read_bytes())
        stage["mutant_sha256"] = record["mutant_sha256"]
        stage["readback_sha256"] = record.get("after_test_sha256")
        stage["restored_sha256"] = sha(original)
        if stage["state"] == "running":
            stage["state"] = "incomplete"
            self.states[c.id] = stage["state"]
        write_json(p, stage)
