# SPDX-License-Identifier: Apache-2.0
"""Offline V2 CLI regressions. Only the TLS test uses a socket, bound to loopback."""

from __future__ import annotations

from contextlib import contextmanager, redirect_stderr, redirect_stdout
from http.server import BaseHTTPRequestHandler, HTTPServer
import io
import json
from pathlib import Path
import socket
import ssl
import sys
import tempfile
import threading
import unittest
from unittest import mock
import urllib.error
import urllib.request

sys.path.insert(0, str(Path(__file__).resolve().parent))
import online  # noqa: E402
from test_online_backup import _fake_inspect_for, _make_synthetic_tls_dir, _make_v2_fixture  # noqa: E402


BASE = "/api/v1/cluster/backup/v2/"
TOKEN = "synthetic-admin-token"


def _response(data: dict) -> io.BytesIO:
    return io.BytesIO(json.dumps({"status": "success", "data": data}).encode())


@contextmanager
def _tls_gateway(root: Path, replies):
    # All identities are generated for this fixture, including the unrelated CA.
    _make_synthetic_tls_dir(root / "tls", b"", node_ids=(1,))
    _make_synthetic_tls_dir(root / "other", b"", node_ids=())
    identity = root / "tls" / "node-1"
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(identity / "cert.pem", identity / "key.pem")
    calls = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            size = int(self.headers.get("Content-Length", "0"))
            payload = json.loads(self.rfile.read(size)) if size else None
            calls.append((self.command, self.path, payload, self.headers.get("Authorization") == "Bearer " + TOKEN))
            status, data = next(replies, (500, {}))
            body = _response(data).getvalue()
            self.send_response(status)
            if status == 302:
                self.send_header("Location", "/unexpected")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        do_POST = do_GET

    with mock.patch.object(socket, "getfqdn", return_value="localhost"), \
            HTTPServer(("127.0.0.1", 0), Handler) as server:
        server.socket = context.wrap_socket(server.socket, server_side=True)
        thread = threading.Thread(target=server.serve_forever, args=(0.02,), daemon=True)
        thread.start()
        try:
            # Preserve TLS hostname verification while bypassing external DNS completely.
            addr = (socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", server.server_address)
            with mock.patch.object(socket, "getaddrinfo", return_value=[addr]):
                yield f"https://node-1.hourwing:{server.server_port}", calls
        finally:
            server.shutdown()
            thread.join()


class OnlineTransportTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.source, self.digest, self.receipt, _, self.config = _make_v2_fixture(self.root)
        self.output = self.root / "download.json"
        self.bundle = self.root / "bundle"
        self.binary = self.root / "hourwing"
        self.binary.touch(mode=0o700)
        self.token = self.root / "token"
        self.token.write_text(TOKEN + "\n", encoding="ascii")
        self.attempt = self.receipt["attempt"]
        self.status = BASE + "status?attempt=" + self.attempt
        self.pending = dict(state="pending", attempt=self.attempt, cut_id=self.receipt["cut_id"])
        self.complete = dict(self.pending, state="complete", receipt=self.receipt)

    def invoke(self, command, *options, url="http://127.0.0.1:1", expect=0):
        argv = [command, "--url", url, "--bearer-token-file", str(self.token)]
        if command == "cut":
            argv.extend(["--receipt", str(self.output)])
        else:
            argv.extend(["--backup", str(self.bundle), "--hourwing-bin", str(self.binary)])
            if command == "create":
                argv.extend(["--config", str(self.config)])
            else:
                argv.extend(["--receipt", str(self.source), "--receipt-sha256", self.digest])
        stdout, stderr = io.StringIO(), io.StringIO()
        with redirect_stdout(stdout), redirect_stderr(stderr), \
                mock.patch.object(urllib.request, "getproxies", return_value={}), \
                mock.patch.object(online, "run_backup_inspect", side_effect=_fake_inspect_for(self.receipt)):
            rc = online.main(argv + list(options))
        out, err = stdout.getvalue(), stderr.getvalue()
        self.assertNotIn(TOKEN, out + err)
        self.assertEqual(rc, expect, err)
        if expect:
            self.assertEqual(out, "")
        return out, err

    def test_default_wait_and_explicit_max_finish_without_polling(self):
        for command, extra, expected in (
            ("cut", [], 5000),
            ("cut", ["--wait-ms", "25000"], 25000),
            ("create", ["--keep-node-snapshots"], 10000),
        ):
            with self.subTest(command=command, wait_ms=expected), \
                    mock.patch.object(urllib.request.OpenerDirector, "open", return_value=_response(self.complete)) as send:
                out, err = self.invoke(command, *extra)
                self.assertIn(command + " OK", out)
                self.assertEqual(err, "")
                send.assert_called_once()
                request = send.call_args.args[0]
                self.assertEqual((request.method, request.selector), ("POST", BASE + "cut"))
                self.assertEqual(json.loads(request.data), {"wait_ms": expected})
                if command == "cut":
                    self.assertEqual(self.output.read_bytes(), self.source.read_bytes())
                    self.output.unlink()

    def test_zero_wait_prints_attempt_once_and_only_publishes_matching_completion(self):
        responses = iter((self.pending, self.pending, self.complete))

        def reply(request, timeout):
            self.assertFalse(self.output.exists())
            if request.method == "GET":
                self.assertIn("pending attempt=" + self.attempt, sys.stderr.getvalue())
                self.assertIsNone(request.data)
            return _response(next(responses))

        with mock.patch.object(urllib.request.OpenerDirector, "open", side_effect=reply) as send, \
                mock.patch.object(online.time, "sleep"):
            out, err = self.invoke("cut", "--cut-id", self.receipt["cut_id"], "--wait-ms", "0")
        requests = [c.args[0] for c in send.call_args_list]
        self.assertEqual([(r.method, r.selector) for r in requests],
                         [("POST", BASE + "cut"), ("GET", self.status), ("GET", self.status)])
        self.assertEqual(json.loads(requests[0].data), {"cut_id": self.receipt["cut_id"], "wait_ms": 0})
        self.assertTrue(all(r.get_header("Authorization") == "Bearer " + TOKEN for r in requests))
        self.assertEqual(err.count("pending attempt="), 1)
        self.assertIn("receipt_sha256=" + self.digest, out)
        self.assertEqual(self.output.read_bytes(), self.source.read_bytes())

    def test_invalid_options_fail_before_any_request(self):
        bad_ca = self.root / "bad.pem"
        bad_ca.write_text("invalid PEM", encoding="ascii")
        with mock.patch.object(urllib.request.OpenerDirector, "open") as send:
            for command in ("cut", "create"):
                for flag, value in (("--wait-ms", "-1"), ("--wait-ms", "25001"), ("--timeout", "0"),
                                    ("--timeout", "-1"), ("--cut-id", "bad..id")):
                    with self.subTest(command=command, flag=flag, value=value):
                        _, err = self.invoke(command, flag, value, expect=1)
                        self.assertIn(flag, err)
            for url, path in (("http://localhost", bad_ca), ("https://localhost", bad_ca),
                              ("https://localhost", self.root / "missing"), ("https://localhost", self.root)):
                with self.subTest(url=url, path=path):
                    _, err = self.invoke("cut", "--ca-file", str(path), url=url, expect=1)
                    self.assertIn("--ca-file", err)
            for url in ("file:///tmp", "https://", "https://user:" + TOKEN + "@localhost", "http://localhost:99999",
                        "http://localhost?key=" + TOKEN, "http://localhost#fragment"):
                _, err = self.invoke("cut", url=url, expect=1)
                self.assertIn("--url", err)
            self.token.write_bytes(TOKEN.encode() + b"\xff")
            _, err = self.invoke("cut", expect=1)
            self.assertIn("invalid bearer token file", err)
            send.assert_not_called()

    def test_failed_or_mismatched_attempt_never_publishes_reposts_or_cleans_up(self):
        failed = dict(self.pending, state="failed", error=TOKEN)
        other = "b" * 32
        for replies, message in (
            ([failed], "failed"),
            ([dict(self.pending, attempt="../bad")], "invalid response attempt"),
            ([self.pending, failed], "failed"),
            ([self.pending, dict(self.complete, attempt=other)], "attempt mismatch"),
            ([self.pending, dict(self.pending, cut_id="other")], "cut_id"),
            ([self.pending, dict(self.pending, state="complete")], "receipt"),
            ([self.pending, dict(self.complete, receipt=dict(self.receipt, attempt=other))], "receipt"),
            ([self.pending, dict(self.complete, receipt=dict(self.receipt, cut_id="other"))], "receipt"),
            ([self.pending, dict(self.complete, receipt=dict(self.receipt, check_passed=False))], "check_passed"),
            ([self.pending, dict(self.pending, state=TOKEN)], "unexpected"),
            ([dict(self.complete, state="pending")], "unexpected"),
        ):
            for command in ("cut", "create"):
                with self.subTest(command=command, message=message), \
                        mock.patch.object(online.time, "sleep"), \
                        mock.patch.object(urllib.request.OpenerDirector, "open",
                                          side_effect=[_response(r) for r in replies]) as send:
                    _, err = self.invoke(command, "--wait-ms", "0", expect=1)
                    self.assertIn(message, err)
                    self.assertEqual([c.args[0].selector for c in send.call_args_list],
                                     [BASE + "cut"] + [self.status] * (len(replies) - 1))
                    self.assertFalse(self.output.exists())
                    self.assertFalse(self.bundle.exists())

    def test_unknown_attempt_after_leader_change_and_untrusted_errors(self):
        class InterruptedBody(io.BytesIO):
            def read(self, size=-1):
                raise ConnectionResetError(TOKEN)

        for failure, message in (
            (urllib.error.HTTPError(self.status, 400, TOKEN, {}, io.BytesIO(
                json.dumps({"status": "error", "error": "unknown backup V2 attempt " + self.attempt}).encode()
            )), "unknown backup V2 attempt"),
            (urllib.error.HTTPError(self.status, 503, TOKEN, {}, io.BytesIO(
                json.dumps({"status": "error", "error": "forwarded: unknown backup V2 attempt " + TOKEN}).encode()
            )), "unknown backup V2 attempt"),
            (urllib.error.HTTPError(self.status, 502, TOKEN, {}, InterruptedBody()), "HTTP 502"),
            (urllib.error.HTTPError(self.status, 401, TOKEN, {}, io.BytesIO(TOKEN.encode())), "HTTP 401"),
            (urllib.error.URLError(TOKEN), "cannot reach"),
            (TimeoutError(TOKEN), "timed out"),
            (io.BytesIO(('{"%s":0,"%s":1}' % (TOKEN, TOKEN)).encode()), "invalid JSON"),
        ):
            with self.subTest(message=message), mock.patch.object(online.time, "sleep"), \
                    mock.patch.object(urllib.request.OpenerDirector, "open",
                                      side_effect=[_response(self.pending), failure]) as send:
                _, err = self.invoke("create", "--wait-ms", "0", expect=1)
                self.assertIn(message, err)
                self.assertIn(self.attempt, err)
                self.assertEqual([c.args[0].method for c in send.call_args_list], ["POST", "GET"])
                self.assertFalse(self.bundle.exists())

    def test_initial_timeout_does_not_retry_and_cleanup_failure_preserves_verified_bundle(self):
        with mock.patch.object(urllib.request.OpenerDirector, "open", side_effect=TimeoutError(TOKEN)) as send:
            _, err = self.invoke("create", "--wait-ms", "0", expect=1)
            self.assertIn("cut outcome unknown", err)
            send.assert_called_once()
            self.assertFalse(self.bundle.exists())

        denied = urllib.error.HTTPError(BASE + "cleanup", 403, TOKEN, {}, io.BytesIO(TOKEN.encode()))
        with mock.patch.object(urllib.request.OpenerDirector, "open", side_effect=[_response(self.complete), denied]) as send:
            _, err = self.invoke("create", expect=1)
            self.assertEqual([c.args[0].selector for c in send.call_args_list], [BASE + "cut", BASE + "cleanup"])
            self.assertIn("HTTP 403", err)
            self.assertIn("--receipt-sha256 " + self.digest, err)
            self.assertEqual((self.bundle / "data" / "cut-receipt.json").read_bytes(), self.source.read_bytes())

    def test_poll_deadline_caps_sleep_and_request_and_rejects_late_completion(self):
        for late_complete in (False, True):
            now = 0.0

            def advance(seconds):
                nonlocal now
                now += seconds

            def reply(request, timeout):
                if request.method == "POST":
                    return _response(self.pending)
                self.assertEqual(timeout, 0.75)
                advance(timeout if late_complete else 0.625)
                return _response(self.complete if late_complete else self.pending)

            with self.subTest(late_complete=late_complete), mock.patch.object(online, "time") as clock, \
                    mock.patch.object(urllib.request.OpenerDirector, "open", side_effect=reply) as send:
                clock.monotonic.side_effect = lambda: now
                clock.sleep.side_effect = advance
                _, err = self.invoke("cut", "--timeout", "1", "--wait-ms", "0", expect=1)
                self.assertIn("timed out", err)
                self.assertEqual(now, 1.0)
                self.assertEqual(send.call_count, 2)
                self.assertFalse(self.output.exists())

    def test_private_ca_on_cut_status_and_both_cleanups_rejects_mismatch_and_redirect(self):
        owners = [{"node_id": n["node_id"], "nonce": n["owner"]["nonce"]} for n in self.receipt["nodes"]]
        payload = {"cut_id": self.receipt["cut_id"], "attempt": self.attempt, "nodes": owners}
        cleaned = dict(payload, nodes=[{"node_id": n["node_id"], "removed": True} for n in owners])
        replies = iter([(302, {}), (200, self.complete), (200, self.pending),
                        (200, self.complete), (200, cleaned), (200, cleaned)])
        with _tls_gateway(self.root, replies) as (url, calls):
            ca = str(self.root / "tls" / "ca.pem")
            wrong_ca = str(self.root / "other" / "ca.pem")
            for endpoint, bundle in ((url, wrong_ca), (url.replace("node-1.hourwing", "127.0.0.1"), ca)):
                _, err = self.invoke("cut", "--ca-file", bundle, url=endpoint, expect=1)
                self.assertIn("certificate verification failed", err)
                self.assertEqual(calls, [])
            _, err = self.invoke("cut", "--ca-file", ca, url=url, expect=1)
            self.assertIn("HTTP 302", err)
            self.assertFalse(self.output.exists())
            self.assertEqual(len(calls), 1)

            self.invoke("cut", "--wait-ms", "0", "--ca-file", ca, url=url)
            self.assertEqual(self.output.read_bytes(), self.source.read_bytes())
            out, _ = self.invoke("create", "--wait-ms", "0", "--ca-file", ca, url=url)
            digest = out.split("sha256=")[1].strip()
            self.invoke("cleanup", "--sha256", digest, "--ca-file", ca, url=url)
            self.assertEqual(calls, [
                ("POST", BASE + "cut", {"wait_ms": 5000}, True),
                ("POST", BASE + "cut", {"wait_ms": 0}, True),
                ("POST", BASE + "cut", {"wait_ms": 0}, True),
                ("GET", self.status, None, True),
                ("POST", BASE + "cleanup", payload, True),
                ("POST", BASE + "cleanup", payload, True),
            ])


if __name__ == "__main__":
    unittest.main()
