#!/usr/bin/env python3
"""Read-only disk inventory for Hourwing local artifacts and caches (HW-15).

Lists directory sizes across the product repository and parent scratch area,
classifying entries by gate / retention category without deleting anything.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys


def dir_size_bytes(path: Path, seen_inodes: set[tuple[int, int]] | None = None) -> int:
    """Recursively sum actual disk usage (st_blocks * 512), deduplicating hardlinks like `du`."""
    total = 0
    if seen_inodes is None:
        seen_inodes = set()
    if not path.exists():
        return 0
    if path.is_symlink() or path.is_file():
        try:
            st = path.lstat()
            if st.st_nlink > 1:
                key = (st.st_dev, st.st_ino)
                if key in seen_inodes:
                    return 0
                seen_inodes.add(key)
            return st.st_blocks * 512 if hasattr(st, "st_blocks") else st.st_size
        except OSError:
            return 0
    stack = [path]
    while stack:
        current = stack.pop()
        try:
            with os.scandir(current) as entries:
                for entry in entries:
                    try:
                        if entry.is_dir(follow_symlinks=False):
                            stack.append(Path(entry.path))
                        else:
                            st = entry.stat(follow_symlinks=False)
                            if st.st_nlink > 1:
                                key = (st.st_dev, st.st_ino)
                                if key in seen_inodes:
                                    continue
                                seen_inodes.add(key)
                            total += st.st_blocks * 512 if hasattr(st, "st_blocks") else st.st_size
                    except OSError:
                        continue
        except OSError:
            continue
    return total


def classify_entry(root_kind: str, name: str) -> tuple[str, str]:
    """Return (category, suggestion) for a directory entry."""
    lower = name.lower()
    if root_kind == "target":
        return ("build-cache", "rebuildable; safe to clear when no local cargo build is active")
    if "target" in lower:
        return ("build-cache", "rebuildable scratch cargo target; review before removing")
    if root_kind == "dot-hourwing":
        if lower.startswith("stage1-") or "20261124" in lower or "20261125" in lower:
            return ("stage1-archive", "historical stage-1 evidence; candidate for offline archive")
        if "20261126" in lower or "20261127" in lower or "20261130" in lower:
            return ("frozen-abc-archive", "pre-M1 frozen A/B/C evidence; candidate for offline archive")
        if "promql" in lower:
            return ("promql-replay", "PromQL replay receipts; small or reproducible")
        return ("local-evidence", "local evidence; verify gate summary exists before archiving")
    if root_kind == "scratch":
        if lower.startswith(("g7-", "m1-g7-")):
            return ("m1-g7-active", "active M1-G7 preflight/cloud receipts; keep until M1-G7 closes")
        if lower.startswith(("r2-independent", "g6-", "p0", "p1-", "p2-")):
            return ("m1-g6-p1-archive", "M1-G6/M1-P1 raw scratch receipts; summaries are in docs/evidence/")
        return ("scratch-misc", "review manually before archiving")
    return ("other", "review manually")


def format_bytes(n: int) -> str:
    units = ("B", "KiB", "MiB", "GiB", "TiB")
    value = float(n)
    for unit in units:
        if value < 1024.0 or unit == units[-1]:
            return f"{value:.1f} {unit}" if unit != "B" else f"{int(value)} B"
        value /= 1024.0
    return f"{n} B"


def collect_inventory(repo_root: Path, scratch_root: Path | None) -> dict:
    items = []
    seen_inodes: set[tuple[int, int]] = set()
    target_dir = repo_root / "engine" / "target"
    if target_dir.exists():
        cat, hint = classify_entry("target", "engine/target")
        items.append({
            "root": "repo",
            "path": str(target_dir),
            "name": "engine/target",
            "bytes": dir_size_bytes(target_dir, seen_inodes),
            "category": cat,
            "suggestion": hint,
        })

    dot_hw = repo_root / ".hourwing"
    if dot_hw.is_dir():
        for child in sorted(dot_hw.iterdir(), key=lambda p: p.name):
            cat, hint = classify_entry("dot-hourwing", child.name)
            items.append({
                "root": ".hourwing",
                "path": str(child),
                "name": child.name,
                "bytes": dir_size_bytes(child, seen_inodes),
                "category": cat,
                "suggestion": hint,
            })

    if scratch_root is not None and scratch_root.is_dir():
        for child in sorted(scratch_root.iterdir(), key=lambda p: p.name):
            cat, hint = classify_entry("scratch", child.name)
            items.append({
                "root": ".hourwing-scratch",
                "path": str(child),
                "name": child.name,
                "bytes": dir_size_bytes(child, seen_inodes),
                "category": cat,
                "suggestion": hint,
            })

    items.sort(key=lambda item: item["bytes"], reverse=True)
    by_category: dict[str, int] = {}
    for item in items:
        by_category[item["category"]] = by_category.get(item["category"], 0) + item["bytes"]

    return {
        "repo_root": str(repo_root),
        "scratch_root": str(scratch_root) if scratch_root is not None else None,
        "total_bytes": sum(item["bytes"] for item in items),
        "by_category": dict(sorted(by_category.items(), key=lambda kv: kv[1], reverse=True)),
        "items": items,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Read-only inventory of Hourwing local caches and evidence directories (never deletes files)."
    )
    parser.add_argument(
        "--repo",
        type=Path,
        default=Path(__file__).resolve().parents[1],
        help="Path to the hourwing repository root.",
    )
    parser.add_argument(
        "--scratch",
        type=Path,
        default=None,
        help="Optional path to external .hourwing-scratch directory (defaults to <repo>/../.hourwing-scratch if present).",
    )
    parser.add_argument("--top", type=int, default=25, help="Maximum individual entries to display in text mode.")
    parser.add_argument("--json", action="store_true", help="Emit JSON output.")
    args = parser.parse_args(argv)

    repo = args.repo.resolve()
    scratch = args.scratch.resolve() if args.scratch is not None else (repo.parent / ".hourwing-scratch")
    if not scratch.exists():
        scratch = None

    report = collect_inventory(repo, scratch)
    if args.json:
        json.dump(report, sys.stdout, indent=2)
        sys.stdout.write("\n")
        return 0

    print(f"Hourwing read-only disk inventory (total: {format_bytes(report['total_bytes'])})")
    print("Note: this tool never deletes files. Confirm before archiving or removing any entry.\n")
    print("By category:")
    for category, size in report["by_category"].items():
        print(f"  {category:20s} {format_bytes(size):>12s}")
    print(f"\nTop {min(args.top, len(report['items']))} entries:")
    for item in report["items"][: args.top]:
        print(f"  {format_bytes(item['bytes']):>12s}  [{item['category']:18s}]  {item['root']}/{item['name']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
