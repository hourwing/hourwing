#!/usr/bin/env python3
"""Unit tests for shared capture helpers, ledger three-state checks, first-error, and cleanup."""

from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import unittest

BENCH_DIR = Path(__file__).resolve().parent
if str(BENCH_DIR) not in sys.path:
    sys.path.insert(0, str(BENCH_DIR))

import capture_common as cap
import cluster


class _StubState:
    def __init__(self) -> None:
        self.ready_calls = 0
        self.ready_after = 2
        self.write_status = 204
        self.export_lines: list[dict] = []
        self.query_payload: dict = {"status": "success", "data": {"resultType": "vector", "result": []}}
        self.status_payload: dict = {
            "status": "success",
            "data": {"replication_factor": 1, "tablets": [{"tablet_id": 1}]},
        }


def _start_stub_server(state: _StubState):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            return

        def do_GET(self):
            if self.path == "/-/ready":
                state.ready_calls += 1
                code = 200 if state.ready_calls >= state.ready_after else 503
                self._send(code, b"ready\n" if code == 200 else b"warming\n")
                return
            if self.path.startswith("/api/v1/query_range") or self.path.startswith("/r/"):
                if "/api/v1/query" in self.path:
                    self._send(200, json.dumps(state.query_payload).encode("utf-8"))
                    return
                if "/api/v1/export" in self.path:
                    body = "\n".join(json.dumps(row) for row in state.export_lines).encode("utf-8")
                    self._send(200, body)
                    return
            if self.path.startswith("/api/v1/query"):
                self._send(200, json.dumps(state.query_payload).encode("utf-8"))
                return
            if self.path.startswith("/api/v1/export"):
                body = "\n".join(json.dumps(row) for row in state.export_lines).encode("utf-8")
                self._send(200, body)
                return
            if self.path == "/api/v1/status/cluster":
                self._send(200, json.dumps(state.status_payload).encode("utf-8"))
                return
            self._send(404, b"not found")

        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            _ = self.rfile.read(length)
            body = b"" if state.write_status == 204 else b"quota exceeded"
            self._send(state.write_status, body)

        def _send(self, code: int, body: bytes):
            self.send_response(code)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, thread


class EventCollisionTests(unittest.TestCase):
    def test_cluster_event_and_append_event_allow_path_key_in_kwargs(self):
        with tempfile.TemporaryDirectory() as tmp:
            log_file = Path(tmp) / "timeline.jsonl"
            cluster.event(log_file, path="/api/v1/write", status=204)
            cap.append_event(log_file, path="/api/v1/query", log_file="kept", status=200)
            lines = [json.loads(line) for line in log_file.read_text(encoding="utf-8").splitlines()]
            self.assertEqual(len(lines), 2)
            self.assertEqual(lines[0]["path"], "/api/v1/write")
            self.assertEqual(lines[1]["path"], "/api/v1/query")
            self.assertEqual(lines[1]["log_file"], "kept")


class CaptureSessionTests(unittest.TestCase):
    def test_write_query_export_status_and_ready_positive_and_negative(self):
        state = _StubState()
        state.export_lines = [
            {
                "metric": {"__name__": "hw_q10_sample", "job": "selftest"},
                "timestamps": [1_700_000_000_000, 1_700_000_001_000],
                "values": [1.5, 2.5],
            }
        ]
        server, thread = _start_stub_server(state)
        try:
            port = server.server_address[1]
            with tempfile.TemporaryDirectory() as tmp:
                evidence = Path(tmp) / "ev"
                session = cap.CaptureSession(evidence)

                ready_res = session.wait_ready(port, timeout=5.0, poll_interval=0.01)
                self.assertEqual(ready_res.status, 200)
                self.assertEqual(state.ready_calls, 2)

                rows = [
                    ({"__name__": "hw_q10_sample", "job": "selftest"}, 1_700_000_000, 1.5),
                    ({"__name__": "hw_q10_sample", "job": "selftest"}, 1_700_000_001, 2.5),
                ]
                write_res = session.write_samples(port, rows)
                self.assertEqual(write_res.status, 204)
                self.assertTrue((write_res.meta_path.parent / "request.bin").is_file())
                self.assertTrue(write_res.response_path.is_file())

                state.write_status = 429
                rejected = session.write_samples(port, rows, route_key="tenant:a", stage="write_rejected")
                self.assertEqual(rejected.status, 429)

                q_res, q_doc = session.query_instant(port, "hw_q10_sample", eval_time=1_700_000_001)
                self.assertEqual(q_res.status, 200)
                self.assertEqual(q_doc["status"], "success")

                qr_res, qr_doc = session.query_range(
                    port, "hw_q10_sample", start=1_700_000_000, end=1_700_000_001, step=1
                )
                self.assertEqual(qr_res.status, 200)
                self.assertEqual(qr_doc["status"], "success")

                ex_res, exported = session.export_series(port, "hw_q10_sample")
                self.assertEqual(ex_res.status, 200)
                self.assertEqual(len(exported), 1)

                st_res, st_doc = session.collect_http_status(port)
                self.assertEqual(st_res.status, 200)
                self.assertEqual(st_doc["data"]["replication_factor"], 1)

                verdict = cap.reconcile_ledger(session.ledger.path, exported)
                self.assertEqual(verdict["status"], "pass")
                self.assertEqual(verdict["acknowledged_batches"], 1)
                self.assertEqual(verdict["acknowledged_points"], 2)

                timeline = [
                    json.loads(line)
                    for line in session.timeline_path.read_text(encoding="utf-8").splitlines()
                ]
                self.assertGreaterEqual(len(timeline), 7)
                self.assertTrue(any(item["path"] == "/api/v1/write" for item in timeline))
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)

    def test_connection_refused_preserves_original_exception_and_timeline(self):
        closed_port = cap.free_ports(1)[0]
        with tempfile.TemporaryDirectory() as tmp:
            evidence = Path(tmp) / "ev"
            session = cap.CaptureSession(evidence, timeout=1.0)
            with self.assertRaises(OSError):
                session.exchange(stage="refused", method="GET", path="/-/ready", port=closed_port)
            timeline = [
                json.loads(line)
                for line in session.timeline_path.read_text(encoding="utf-8").splitlines()
            ]
            self.assertEqual(len(timeline), 1)
            self.assertEqual(timeline[0]["path"], "/-/ready")
            self.assertIn("error", timeline[0])

    def test_local_http_path_validation_rejects_external_or_relative_paths(self):
        self.assertEqual(cap.validate_local_http_path("/-/ready"), "/-/ready")
        with self.assertRaises(ValueError):
            cap.validate_local_http_path("//evil.example/api")
        with self.assertRaises(ValueError):
            cap.validate_local_http_path("api/v1/write")

    def test_wait_ready_detects_early_process_exit(self):
        port = cap.free_ports(1)[0]
        proc = subprocess.Popen([sys.executable, "-c", "import sys; sys.exit(7)"])
        proc.wait(timeout=5)
        with tempfile.TemporaryDirectory() as tmp:
            session = cap.CaptureSession(Path(tmp) / "ev")
            with self.assertRaisesRegex(RuntimeError, "exited before ready with code 7"):
                session.wait_ready(port, timeout=2.0, poll_interval=0.01, proc=proc)


class LedgerReconcileThreeStateTests(unittest.TestCase):
    def _write_ledger(self, path: Path, rows: list[tuple[dict[str, str], int, float]], status: int = 204):
        ledger = cap.AckLedger(path)
        ledger.record_batch(
            rows=rows,
            status=status,
            exchange_id="0001-write-http",
            request_sha256="deadbeef",
        )
        return ledger

    def test_positive_pass_with_optional_unacknowledged_visible_point(self):
        with tempfile.TemporaryDirectory() as tmp:
            ledger_path = Path(tmp) / "confirmed.jsonl"
            rows = [
                ({"__name__": "m", "pod": "a"}, 100, 10.0),
                ({"__name__": "m", "pod": "a"}, 101, 20.0),
            ]
            self._write_ledger(ledger_path, rows, status=204)
            exported = [
                {
                    "metric": {"__name__": "m", "pod": "a"},
                    "timestamps": [100_000, 101_000, 102_000],
                    "values": [10.0, 20.0, 30.0],
                }
            ]
            res = cap.reconcile_ledger(ledger_path, exported)
            self.assertEqual(res["status"], "pass")
            self.assertEqual(res["missing_points"], 0)
            self.assertEqual(res["value_mismatches"], 0)
            self.assertEqual(res["duplicate_points"], 0)
            self.assertEqual(res["unacknowledged_visible_points"], 1)

    def test_negative_missing_mismatch_and_duplicate_points_fail(self):
        with tempfile.TemporaryDirectory() as tmp:
            ledger_path = Path(tmp) / "confirmed.jsonl"
            rows = [
                ({"__name__": "m", "pod": "a"}, 100, 10.0),
                ({"__name__": "m", "pod": "a"}, 101, 20.0),
            ]
            self._write_ledger(ledger_path, rows, status=204)

            # Missing one point
            missing_res = cap.reconcile_ledger(
                ledger_path,
                [{"metric": {"__name__": "m", "pod": "a"}, "timestamps": [100_000], "values": [10.0]}],
            )
            self.assertEqual(missing_res["status"], "fail")
            self.assertEqual(missing_res["missing_points"], 1)
            self.assertEqual(missing_res["first_diff"]["kind"], "missing")

            # Value mismatch
            mismatch_res = cap.reconcile_ledger(
                ledger_path,
                [
                    {
                        "metric": {"__name__": "m", "pod": "a"},
                        "timestamps": [100_000, 101_000],
                        "values": [10.0, 99.0],
                    }
                ],
            )
            self.assertEqual(mismatch_res["status"], "fail")
            self.assertEqual(mismatch_res["value_mismatches"], 1)
            self.assertEqual(mismatch_res["first_diff"]["kind"], "value_mismatch")

            # Duplicate point
            dup_res = cap.reconcile_ledger(
                ledger_path,
                [
                    {
                        "metric": {"__name__": "m", "pod": "a"},
                        "timestamps": [100_000, 100_000, 101_000],
                        "values": [10.0, 10.0, 20.0],
                    }
                ],
            )
            self.assertEqual(dup_res["status"], "fail")
            self.assertEqual(dup_res["duplicate_points"], 1)
            self.assertEqual(dup_res["first_diff"]["kind"], "duplicate")

    def test_missing_evidence_paths(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)

            # 1. Missing ledger file
            r1 = cap.reconcile_ledger(root / "absent.jsonl", [])
            self.assertEqual(r1["status"], "missing_evidence")
            self.assertTrue(r1["missing_evidence"])

            # 2. Only rejected batch (0 acknowledged)
            rej_path = root / "rejected.jsonl"
            self._write_ledger(rej_path, [({"__name__": "m"}, 100, 1.0)], status=503)
            r2 = cap.reconcile_ledger(rej_path, [])
            self.assertEqual(r2["status"], "missing_evidence")

            # 3. Exported rows is None
            ok_path = root / "ok.jsonl"
            self._write_ledger(ok_path, [({"__name__": "m"}, 100, 1.0)], status=204)
            r3 = cap.reconcile_ledger(ok_path, None)
            self.assertEqual(r3["status"], "missing_evidence")

            # 4. Malformed exported row (mismatched timestamps/values length)
            r4 = cap.reconcile_ledger(
                ok_path,
                [{"metric": {"__name__": "m"}, "timestamps": [100_000, 101_000], "values": [1.0]}],
            )
            self.assertEqual(r4["status"], "missing_evidence")


class FirstErrorAndCleanupTests(unittest.TestCase):
    def test_first_error_is_never_overwritten_by_secondary_or_cleanup_errors(self):
        with tempfile.TemporaryDirectory() as tmp:
            evidence = Path(tmp) / "ev"
            recorder = cap.FirstErrorRecorder(evidence)
            try:
                raise ConnectionRefusedError("first failure")
            except ConnectionRefusedError as exc:
                recorder.record("ready", exc, port=9999)

            try:
                raise RuntimeError("later failure")
            except RuntimeError as exc:
                recorder.record("status", exc)

            try:
                raise PermissionError("cleanup glitch")
            except PermissionError as exc:
                recorder.record_cleanup_error("remove_work", exc)

            saved = json.loads(recorder.json_path.read_text(encoding="utf-8"))
            self.assertEqual(saved["stage"], "ready")
            self.assertEqual(saved["error_type"], "ConnectionRefusedError")
            self.assertIn("first failure", recorder.text_path.read_text(encoding="utf-8"))
            self.assertEqual(len(recorder.secondary_log.read_text(encoding="utf-8").splitlines()), 1)
            self.assertEqual(len(recorder.cleanup_log.read_text(encoding="utf-8").splitlines()), 1)

    def test_capture_run_records_and_reraises(self):
        with tempfile.TemporaryDirectory() as tmp:
            evidence = Path(tmp) / "ev"
            with self.assertRaisesRegex(ValueError, "boom"):
                with cap.capture_run(evidence, stage="probe"):
                    raise ValueError("boom")
            saved = json.loads((evidence / "first_error.json").read_text(encoding="utf-8"))
            self.assertEqual(saved["stage"], "probe")
            self.assertEqual(saved["error_type"], "ValueError")

    def test_cleanup_processes_and_path(self):
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp) / "work"
            work.mkdir()
            (work / "file.txt").write_text("data", encoding="utf-8")
            proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
            report = cap.cleanup_processes({"sleeper": proc}, timeout=5.0)
            self.assertIsNotNone(report["sleeper"]["returncode"])
            self.assertTrue(cap.cleanup_path(work))
            self.assertFalse(work.exists())


if __name__ == "__main__":
    unittest.main()
