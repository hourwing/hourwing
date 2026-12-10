#!/usr/bin/env python3
"""Compare two full Prometheus 3.16.0 audits and group directive differences."""

import argparse
from collections import Counter, defaultdict
import hashlib
import json
from pathlib import Path
import re

from compatibility import ARCHIVE_SHA256, CASES, CHECKS, CORRECTED_SHA256, REFERENCE, REVISION, case_key


REFERENCE_SOURCE = (Path(__file__).resolve().parents[3]
                    / ".hourwing/promql-local-20261126/reference-go/prometheus-3.16.0")
PROVENANCE = {
    "reference": REFERENCE, "reference_revision": REVISION, "mode": "full", "fixture_format": 2,
    "reference_archive_sha256": ARCHIVE_SHA256, "corpus_semantic_sha256": CORRECTED_SHA256,
}
STATUSES = ("pass", "diff", "blocked")
GROUP_ACTIONS = {
    "info": ("info",),
    "integral": ("integral",),
    "fill": ("fill", "fill_left", "fill_right"),
    "start_end_step_range": ("start", "end", "step", "range"),
    "min_max_of": ("min_of", "max_of"),
    "limitk_limit_ratio": ("limitk", "limit_ratio"),
    "histogram_quantiles": ("histogram_quantiles",),
    "sort_by_label": ("sort_by_label", "sort_by_label_desc"),
    "ts_of": ("ts_of_first_over_time", "ts_of_last_over_time", "ts_of_min_over_time", "ts_of_max_over_time"),
    "mad_over_time": ("mad_over_time",),
    "double_exponential_smoothing": ("double_exponential_smoothing",),
    "start_timestamps": ("start_timestamp",),
}
ACTION_GROUP = {action: group for group, actions in GROUP_ACTIONS.items() for action in actions}
FLAG_GROUP = {
    "promql-binop-fill-modifiers": "fill",
    "promql-unquoted-utf8-names": "unquoted_utf8_names",
    "promql-delayed-name-removal": "delayed_name_removal",
    "use-start-timestamps": "start_timestamps",
}
TOKENS = re.compile(r'''"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|`[^`]*`|#[^\n]*|[\w:.]+|[^\s]''')
UNSUPPORTED = re.compile(r"\bunsupported (?:function|aggregation|modifier) ([a-z_][a-z_0-9]*)\b")
# Match the directive headers used by the pinned promqltest parser.
EVAL = (
    re.compile(r"eval(?:_(?:fail|warn|ordered|info))?\s+instant\s+(?:at\s+.+?)?\s+(.+)"),
    re.compile(r"eval(?:_(?:fail|warn|info))?\s+range\s+from\s+.+\s+to\s+.+\s+step\s+.+?\s+(.+)"),
)


def index_rows(dispositions):
    rows = {}
    for row in dispositions:
        key = case_key(row)
        if key in rows:
            raise ValueError(f"duplicate directive {key}")
        flags = row["feature_flags"]
        status = row["status"]
        checks, failed = row["checks_executed"], row["checks_failed"]
        if (not isinstance(flags, list) or any(not isinstance(flag, str) or not flag for flag in flags)
                or len(set(flags)) != len(flags) or row["stability"] != ("experimental" if flags else "stable")
                or status not in STATUSES or not 0 <= failed <= checks or bool(failed) != (status == "diff")
                or bool(checks) != (status != "blocked") or bool(row.get("reason")) != (status != "pass")):
            raise ValueError(f"invalid disposition at {key}")
        if status == "diff":
            difference = row["difference"]
            fields = row["difference_fields"]
            if (not 1 <= row["check_index"] <= checks - failed + 1 or not row["query"].get("expr")
                    or difference["reason"] != row["reason"] or not fields.get(difference["field"])
                    or any(count <= 0 for count in fields.values()) or sum(fields.values()) != failed):
                raise ValueError(f"inconsistent first failed check at {key}")
        elif status == "blocked" and row["blocked_load"] != row["fixture"]["corpus_record"]:
            raise ValueError(f"inconsistent first rejected load at {key}")
        rows[key] = row
    return rows


def read_audit(path):
    raw = path.read_bytes()
    audit = json.loads(raw)
    if any(audit.get(key) != value for key, value in PROVENANCE.items()):
        raise ValueError(f"{path}: expected a full audit for the pinned corrected corpus")
    rows = index_rows(audit["dispositions"])
    if (len(rows) != audit["directives"] or len(rows) != CASES or audit["checks_generated"] != CHECKS
            or sum(row["checks_executed"] for row in rows.values()) != audit["checks_executed"]
            or Counter(row["status"] for row in rows.values()) != audit["counts"]):
        raise ValueError(f"{path}: audit totals disagree with the dispositions")
    receipt = {key: audit[key] for key in (
        "binary_sha256", "corpus_sha256", "checks_generated", "checks_executed", "counts",
    )}
    return rows, {"path": str(path.resolve()), "sha256": hashlib.sha256(raw).hexdigest(), **receipt}


def verify_source(rows, source):
    testdata = source / "promql/promqltest"
    files = {}
    for (file, line), row in rows.items():
        if not re.fullmatch(r"testdata/[\w-]+\.test", file) or type(line) is not int or line < 1:
            raise ValueError(f"invalid upstream location {file}:{line}")
        if file not in files:
            files[file] = (testdata / file).read_text(encoding="utf-8").splitlines()
        lines = files[file]
        if line > len(lines):
            raise ValueError(f"directive line is outside {testdata / file}:{line}")
        header = lines[line - 1].strip()
        if not any((match := pattern.fullmatch(header)) and match[1] == row["expr"] for pattern in EVAL):
            raise ValueError(f"directive expression disagrees with {testdata / file}:{line}")


def expression_actions(expr):
    tokens = TOKENS.findall(expr.lower())
    return {token for token, following in zip(tokens, tokens[1:])
            if token in ACTION_GROUP and (following == "(" or (
                token in GROUP_ACTIONS["limitk_limit_ratio"] and following in {"by", "without"}))}


def unsupported_action(row):
    category = row["category"]
    if category.startswith("unsupported_"):
        return category.removeprefix("unsupported_")
    match = UNSUPPORTED.search(row.get("difference", {}).get("error", ""))
    return match[1] if match else None


def classify(before, after):
    flags = set(before["feature_flags"]) | set(after["feature_flags"])
    if not flags:
        return "stable", [], []
    syntax = expression_actions(before["expr"])
    reported = [action for row in (before, after) if (action := unsupported_action(row))]
    groups = {ACTION_GROUP.get(action, "unknown_experimental") for action in syntax | set(reported)}
    flagged = {FLAG_GROUP[flag] for flag in flags if flag in FLAG_GROUP}
    # Delayed name removal and sample start timestamps can affect other functions.
    candidates = groups | (flagged & {"unquoted_utf8_names", "fill"})
    if not candidates:
        candidates = set(flagged)
        if flags - FLAG_GROUP.keys():
            candidates.add("unknown_experimental")
    actions = syntax | set(reported) | (flagged - groups)
    if len(candidates) == 1:
        group = next(iter(candidates))
    else:
        # For a mixed expression prefer the first unsupported operation recorded
        # by the baseline, then the candidate. Preserve unresolved candidates.
        group = ACTION_GROUP.get(reported[0], "unknown_experimental") if reported else "unknown_experimental"
    return group, sorted(actions), sorted(candidates)


def outcome(row):
    result = {key: row[key] for key in ("status", "stability", "category", "checks_executed", "checks_failed")}
    result["flags"] = sorted(row["feature_flags"])
    result["first_failure"] = None
    if row["status"] == "diff":
        result["first_failure"] = {
            "kind": "query", "check_index": row["check_index"], "query": row["query"],
            **row["difference"],
        }
        result["difference_fields"] = row["difference_fields"]
    elif row["status"] == "blocked":
        result["first_failure"] = {"kind": "fixture", "corpus_record": row["blocked_load"],
                                   "reason": row["reason"], "fixture": row["fixture"]}
    return result


def compare_rows(before, after):
    if before.keys() != after.keys():
        raise ValueError(f"directive sets differ: {len(before.keys() - after.keys())} only before, "
                         f"{len(after.keys() - before.keys())} only after")
    groups = defaultdict(lambda: {"before": Counter(), "after": Counter(), "transitions": Counter()})
    differences = []
    for (file, line), old in sorted(before.items()):
        new = after[file, line]
        if old["expr"] != new["expr"]:
            raise ValueError(f"directive expression changed at {file}:{line}")
        group, actions, candidates = classify(old, new)
        old_status, new_status = old["status"], new["status"]
        transition = f"{old_status}->{new_status}"
        counts = groups[group]
        counts["before"][old_status] += 1
        counts["after"][new_status] += 1
        counts["transitions"][transition] += 1
        previous, current = outcome(old), outcome(new)
        if transition == "pass->pass" and previous == current:
            continue
        if old_status == "pass" and new_status != "pass":
            change = "new_regression"
        elif new_status == "pass" and old_status != "pass":
            change = "resolved"
        elif new_status == "pass":
            change = "metadata_changed"
        else:
            change = "still_failing" if previous == current else "failure_changed"
        differences.append({"file": file, "line": line, "expr": old["expr"], "group": group,
                            "actions": actions, "group_candidates": candidates, "transition": transition,
                            "change": change, "new_regression": change == "new_regression",
                            "before": previous, "after": current})
    def open_count(group, side):
        counts = groups[group][side]
        return counts["diff"] + counts["blocked"]

    group_order = sorted(groups, key=lambda group: (-open_count(group, "before"), group))
    entries = sorted(differences, key=lambda entry: (
        not entry["new_regression"], entry["after"]["status"] == "pass",
        -open_count(entry["group"], "after"), entry["group"], entry["file"], entry["line"],
    ))
    return {group: groups[group] for group in group_order}, entries


def compare(before_path, after_path, source):
    before, before_receipt = read_audit(before_path)
    after, after_receipt = read_audit(after_path)
    groups, differences = compare_rows(before, after)
    verify_source(before, source)
    return {
        "schema": 1, "reference": REFERENCE, "reference_revision": REVISION,
        "reference_source": str(source.resolve()), "corpus_semantic_sha256": CORRECTED_SHA256,
        "directives": len(before), "before": before_receipt, "after": after_receipt,
        "changes": dict(sorted(Counter(entry["change"] for entry in differences).items())),
        "groups": groups, "differences": differences,
    }


def code(text):
    runs = re.findall(r"`+", str(text))
    fence = "`" * (max(map(len, runs), default=0) + 1)
    return f"{fence} {text} {fence}"


def status_counts(counts):
    return " / ".join(str(counts.get(status, 0)) for status in STATUSES)


def failure_text(failure, expr):
    if failure["kind"] == "fixture":
        return f"fixture load #{failure['corpus_record']} · {code(failure['reason'])}"
    query = failure["query"]
    timing = ", ".join(f"{key}={query[key]} ms" for key in ("at", "start", "end", "step") if key in query)
    query_expr = f" {code(query['expr'])}" if query["expr"] != expr else ""
    error = failure.get("error")
    detail = f" · {code(error)}" if error and error != failure["reason"] else ""
    return f"check #{failure['check_index']} ({timing}){query_expr} · {code(failure['reason'])}{detail}"


def markdown(report):
    changes = report["changes"]
    lines = [
        "# PromQL directive differences", "",
        f"{report['reference']} · {report['directives']} directives · "
        f"{len(report['differences'])} listed · {changes.get('new_regression', 0)} new regressions", "",
        f"Resolved {changes.get('resolved', 0)} · Still failing with identical evidence "
        f"{changes.get('still_failing', 0)} · Failure evidence changed {changes.get('failure_changed', 0)}", "",
        f"- Before {code(report['before']['path'])}", f"- After {code(report['after']['path'])}", "",
        "A new regression is a previously passing directive that now differs or is blocked. "
        "Each directive contributes to one group. Its actions and flags can overlap.", "",
        "## Dispositions by group", "",
        "| Group | Before pass / diff / blocked | After pass / diff / blocked | New regressions |",
        "| --- | ---: | ---: | ---: |",
    ]
    for group, counts in report["groups"].items():
        transitions = counts["transitions"]
        regressions = transitions.get("pass->diff", 0) + transitions.get("pass->blocked", 0)
        lines.append(f"| {code(group)} | {status_counts(counts['before'])} | "
                     f"{status_counts(counts['after'])} | {regressions} |")
    lines.extend([f"| **Total** | {status_counts(report['before']['counts'])} | "
                  f"{status_counts(report['after']['counts'])} | {changes.get('new_regression', 0)} |",
                  "", "## Directive details"])
    section = None
    for entry in report["differences"]:
        group = entry["group"]
        label = ("New regressions" if entry["new_regression"] else
                 "Passing now" if entry["after"]["status"] == "pass" else "Remaining")
        heading = f"{label} · {group}"
        if section != heading:
            lines.extend(["", f"### {heading}"])
            section = heading
        previous, current = entry["before"], entry["after"]
        flags = " → ".join(", ".join(side["flags"]) or "none" for side in (previous, current))
        actions = ", ".join(entry["actions"]) or "none identified"
        checks = " → ".join(f"{side['checks_failed']}/{side['checks_executed']}" for side in (previous, current))
        lines.extend(["", f"- **{entry['file']}:{entry['line']}** {code(entry['expr'])}",
                      f"  - **{previous['status']} → {current['status']}** · {entry['change'].replace('_', ' ')}"
                      f" · Failed/executed {checks}",
                      f"  - Actions {code(actions)} · Flags {code(flags)}"])
        if len(entry["group_candidates"]) > 1:
            lines.append(f"  - Candidate groups {code(', '.join(entry['group_candidates']))}")
        first, second = previous["first_failure"], current["first_failure"]
        if first is not None and first == second:
            lines.append(f"  - Before and after {failure_text(first, entry['expr'])}")
        else:
            for label, failure in (("Before", first), ("After", second)):
                if failure is not None:
                    lines.append(f"  - {label} {failure_text(failure, entry['expr'])}")
    if not report["differences"]:
        lines.extend(["", "No directive differences."])
    return "\n".join(lines) + "\n"


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--before", type=Path, required=True)
    cli.add_argument("--after", type=Path, required=True)
    cli.add_argument("--reference-source", type=Path, default=REFERENCE_SOURCE)
    cli.add_argument("--output-dir", type=Path, required=True, help="new directory for the JSON and Markdown reports")
    args = cli.parse_args()
    try:
        report = compare(args.before, args.after, args.reference_source)
        args.output_dir.mkdir()
        (args.output_dir / "experimental-diff.json").write_text(
            json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8",
        )
        (args.output_dir / "experimental-diff.md").write_text(markdown(report), encoding="utf-8")
    except (OSError, KeyError, TypeError, ValueError) as exc:
        cli.error(str(exc))
    print(f"{len(report['differences'])} directives listed, "
          f"{report['changes'].get('new_regression', 0)} new regressions · {args.output_dir}")


if __name__ == "__main__":
    main()
