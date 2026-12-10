#!/usr/bin/env python3
"""Unit tests for tools/disk_inventory.py (read-only guarantee and classification)."""

from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

TOOLS_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(TOOLS_DIR))
import disk_inventory  # noqa: E402


class DiskInventoryTests(unittest.TestCase):
    def test_inventory_classifies_and_never_modifies_files(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            repo = base / "hourwing"
            scratch = base / ".hourwing-scratch"
            files = [
                repo / "engine" / "target" / "debug" / "bin.o",
                repo / ".hourwing" / "stage1-closeout-20261124" / "data.bin",
                repo / ".hourwing" / "failover-20261127.abc" / "log.txt",
                scratch / "g7-cvm-longrun" / "receipt.json",
                scratch / "p0b-acceptance-target" / "artifact.o",
                scratch / "r2-independent-verify-c6bf93e" / "summary.json",
            ]
            for path in files:
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(b"x" * 4096)

            report = disk_inventory.collect_inventory(repo, scratch)
            categories = {item["name"]: item["category"] for item in report["items"]}
            self.assertEqual(categories["engine/target"], "build-cache")
            self.assertEqual(categories["stage1-closeout-20261124"], "stage1-archive")
            self.assertEqual(categories["failover-20261127.abc"], "frozen-abc-archive")
            self.assertEqual(categories["g7-cvm-longrun"], "m1-g7-active")
            self.assertEqual(categories["p0b-acceptance-target"], "build-cache")
            self.assertEqual(categories["r2-independent-verify-c6bf93e"], "m1-g6-p1-archive")
            self.assertGreater(report["total_bytes"], 0)

            proc = subprocess.run(
                [sys.executable, "-B", str(TOOLS_DIR / "disk_inventory.py"), "--repo", str(repo), "--scratch", str(scratch), "--json"],
                check=True,
                capture_output=True,
                text=True,
            )
            parsed = json.loads(proc.stdout)
            self.assertEqual(parsed["total_bytes"], report["total_bytes"])
            for path in files:
                self.assertTrue(path.is_file(), f"read-only tool must preserve {path}")

    def test_cross_directory_hardlinks_counted_once(self) -> None:
        import os

        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            repo = base / "hourwing"
            dir_a = repo / ".hourwing" / "a-20261127"
            dir_b = repo / ".hourwing" / "b-20261127"
            dir_a.mkdir(parents=True)
            dir_b.mkdir(parents=True)
            src = dir_a / "shared.img"
            src.write_bytes(b"z" * 65536)
            os.link(src, dir_b / "shared.img")

            single_size = disk_inventory.dir_size_bytes(dir_a)
            report = disk_inventory.collect_inventory(repo, None)
            self.assertEqual(report["total_bytes"], single_size)
            self.assertEqual(report["by_category"]["frozen-abc-archive"], single_size)


if __name__ == "__main__":
    unittest.main()
