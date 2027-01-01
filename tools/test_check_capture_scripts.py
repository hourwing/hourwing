#!/usr/bin/env python3
"""Regression tests for `tools/check_capture_scripts.py` covering all 4 historical capture failures."""

from __future__ import annotations

import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout

TOOLS_DIR = Path(__file__).resolve().parent
REPO_ROOT = TOOLS_DIR.parent
if str(TOOLS_DIR) not in sys.path:
    sys.path.insert(0, str(TOOLS_DIR))

import check_capture_scripts as checker


class HistoricalCounterexampleTests(unittest.TestCase):
    def _run_cli(self, *paths: Path, as_json: bool = False) -> tuple[int, str, str]:
        argv = [*(["--json"] if as_json else []), *[str(p) for p in paths]]
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = checker.main(argv)
        return code, out.getvalue(), err.getvalue()

    def test_counterexample_1_live_py_http_shadows_http_client(self):
        """Historical case 1: `def http(...)` shadows `import http.client` inside the function."""
        source = (
            "import http.client\n"
            "def http(node, key, path):\n"
            "    conn = http.client.HTTPConnection('127.0.0.1', 9200 + node, timeout=12)\n"
            "    return conn\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            sample = Path(tmp) / "live.py"
            sample.write_text(source, encoding="utf-8")
            code, out, _ = self._run_cli(sample, as_json=True)
            self.assertEqual(code, 1)
            report = json.loads(out)
            self.assertEqual(report["finding_count"], 1)
            finding = report["findings"][0]
            self.assertEqual(finding["code"], "CAP001")
            self.assertEqual(finding["line"], 2)
            self.assertIn("http.client", finding["message"])
            self.assertIn("line 3", finding["message"])

    def test_counterexample_2_row10_capture_py_http_shadows_http_client_in_profile(self):
        """Historical case 2: `def http(...)` shadows `import http.client` used later in `profile()`."""
        source = (
            "import http.client\n"
            "def http(work, node, port, out_dir):\n"
            "    return work, node, port, out_dir\n"
            "def profile(frame):\n"
            "    return frame.f_code.co_filename == http.client.__file__\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            sample = Path(tmp) / "capture.py"
            sample.write_text(source, encoding="utf-8")
            code, out, _ = self._run_cli(sample, as_json=True)
            self.assertEqual(code, 1)
            report = json.loads(out)
            self.assertEqual(report["finding_count"], 1)
            finding = report["findings"][0]
            self.assertEqual(finding["code"], "CAP001")
            self.assertEqual(finding["line"], 2)
            self.assertIn("line 5", finding["message"])

    def test_counterexample_3_backfill_observe_py_http_shadows_http_client(self):
        """Historical case 3: `def http(...)` emits intent then fails creating `http.client.HTTPConnection`."""
        source = (
            "import http.client\n"
            "seq = 0\n"
            "def http(tag, url, port, timeout=3):\n"
            "    global seq\n"
            "    seq += 1\n"
            "    conn = http.client.HTTPConnection('127.0.0.1', port, timeout=timeout)\n"
            "    conn.request('GET', url)\n"
            "    return tag, conn\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            sample = Path(tmp) / "observe.py"
            sample.write_text(source, encoding="utf-8")
            code, out, _ = self._run_cli(sample, as_json=True)
            self.assertEqual(code, 1)
            report = json.loads(out)
            self.assertEqual(report["finding_count"], 1)
            finding = report["findings"][0]
            self.assertEqual(finding["code"], "CAP001")
            self.assertEqual(finding["line"], 3)
            self.assertIn("line 6", finding["message"])

    def test_counterexample_4a_path_parameter_collision_across_modules(self):
        """Historical case 4 (e6658/e6661): `event(path, **data)` collides with `rec['path']`."""
        cluster_src = (
            "import json\n"
            "def event(path, **data):\n"
            "    with path.open('a') as stream:\n"
            "        stream.write(json.dumps(data) + '\\n')\n"
        )
        capture_src = (
            "import contextlib\n"
            "from pathlib import Path\n"
            "from cluster import event\n"
            "LOG = Path('timeline.jsonl')\n"
            "@contextlib.contextmanager\n"
            "def exchange(kind, **data):\n"
            "    rec = dict(kind=kind, **data)\n"
            "    try:\n"
            "        yield rec\n"
            "    finally:\n"
            "        event(LOG, **rec)\n"
            "def request(endpoint, path):\n"
            "    with exchange('http', endpoint=endpoint, path=path) as rec:\n"
            "        return rec\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            cluster_file = Path(tmp) / "cluster.py"
            capture_file = Path(tmp) / "capture.py"
            cluster_file.write_text(cluster_src, encoding="utf-8")
            capture_file.write_text(capture_src, encoding="utf-8")

            c_code, c_out, _ = self._run_cli(cluster_file, as_json=True)
            self.assertEqual(c_code, 1)
            c_findings = json.loads(c_out)["findings"]
            self.assertTrue(any(f["code"] == "CAP002" and f["line"] == 2 for f in c_findings))

            cap_code, cap_out, _ = self._run_cli(capture_file, as_json=True)
            self.assertEqual(cap_code, 1)
            cap_findings = json.loads(cap_out)["findings"]
            self.assertTrue(any(f["code"] == "CAP003" and f["line"] == 11 for f in cap_findings))

    def test_counterexample_4b_copied_helper_missing_utc_ms_import(self):
        """Historical case 4 (e6658 follow-up): copied `event` forgets `utc_ms`, causing NameError."""
        capture_src = (
            "import json\n"
            "def event(log_file, /, **data):\n"
            "    with log_file.open('a') as stream:\n"
            "        stream.write(json.dumps({'at_unix_ms': utc_ms(), **data}) + '\\n')\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            sample = Path(tmp) / "capture_fixed.py"
            sample.write_text(capture_src, encoding="utf-8")
            code, out, _ = self._run_cli(sample, as_json=True)
            self.assertEqual(code, 1)
            findings = json.loads(out)["findings"]
            self.assertTrue(
                any(f["code"] == "CAP004" and f["line"] == 4 and "utc_ms" in f["message"] for f in findings)
            )

    def test_positive_clean_capture_script_passes_with_zero_findings(self):
        cluster_src = (
            "import json\n"
            "import time\n"
            "def utc_ms():\n"
            "    return time.time_ns() // 1_000_000\n"
            "def event(log_file, /, **data):\n"
            "    with log_file.open('a') as stream:\n"
            "        stream.write(json.dumps({'at_unix_ms': utc_ms(), **data}) + '\\n')\n"
        )
        capture_src = (
            "import contextlib\n"
            "import http.client as http_client\n"
            "from pathlib import Path\n"
            "from cluster import event\n"
            "LOG = Path('timeline.jsonl')\n"
            "def send_http(port, path):\n"
            "    conn = http_client.HTTPConnection('127.0.0.1', port, timeout=5)\n"
            "    conn.request('GET', path)\n"
            "    return conn.getresponse()\n"
            "@contextlib.contextmanager\n"
            "def exchange(kind, **data):\n"
            "    rec = dict(kind=kind, **data)\n"
            "    try:\n"
            "        yield rec\n"
            "    finally:\n"
            "        event(LOG, **rec)\n"
            "def request(port, path):\n"
            "    with exchange('http', port=port, path=path):\n"
            "        return send_http(port, path)\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            cluster_file = Path(tmp) / "cluster.py"
            capture_file = Path(tmp) / "capture.py"
            cluster_file.write_text(cluster_src, encoding="utf-8")
            capture_file.write_text(capture_src, encoding="utf-8")
            code, out, _ = self._run_cli(cluster_file, capture_file, as_json=True)
            self.assertEqual(code, 0)
            self.assertEqual(json.loads(out)["finding_count"], 0)

    def test_missing_path_exits_2(self):
        with tempfile.TemporaryDirectory() as tmp:
            code, _, err = self._run_cli(Path(tmp) / "does-not-exist.py")
            self.assertEqual(code, 2)
            self.assertIn("does not exist", err)

    def test_repository_capture_and_tool_scripts_pass(self):
        code, out, _ = self._run_cli(
            REPO_ROOT / "tests" / "functional",
            REPO_ROOT / "bench" / "product-path",
            REPO_ROOT / "tools",
            as_json=True,
        )
        self.assertEqual(code, 0, out)
        report = json.loads(out)
        self.assertEqual(report["finding_count"], 0)
        self.assertGreater(report["checked_files"], 0)


if __name__ == "__main__":
    unittest.main()
