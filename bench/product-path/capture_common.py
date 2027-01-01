#!/usr/bin/env python3
"""Shared capture, ledger, first-error, and cleanup helpers for Hourwing runs."""

from __future__ import annotations

import contextlib
import ctypes
from dataclasses import dataclass
import hashlib
import http.client as http_client
import json
import math
import os
from pathlib import Path
import platform
import shutil
import socket
import subprocess
import time
import traceback
from typing import Any
from urllib.parse import urlencode

from cluster import WRITE_HEADERS, peer_status
from wire import write_payload

DEFAULT_HOST = "127.0.0.1"


def utc_ms() -> int:
    return time.time_ns() // 1_000_000


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def save_json(path: Path, data: Any, *, overwrite: bool = False) -> Path:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    mode = "w" if overwrite else "x"
    with target.open(mode, encoding="utf-8") as stream:
        json.dump(data, stream, indent=2, sort_keys=True, allow_nan=False)
        stream.write("\n")
    return target


def append_event(log_file: Path, /, **data: Any) -> dict[str, Any]:
    """Append one JSONL record. `log_file` is positional-only to avoid **data key collisions."""
    target = Path(log_file)
    target.parent.mkdir(parents=True, exist_ok=True)
    record = {"at_unix_ms": utc_ms(), **data}
    with target.open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(record, sort_keys=True, allow_nan=False) + "\n")
    return record


def free_ports(count: int, host: str = DEFAULT_HOST) -> list[int]:
    if count <= 0:
        raise ValueError("count must be positive")
    sockets: list[socket.socket] = []
    try:
        for _ in range(count):
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.bind((host, 0))
            sockets.append(sock)
        return [sock.getsockname()[1] for sock in sockets]
    finally:
        for sock in sockets:
            sock.close()


def is_port_free(port: int, host: str = DEFAULT_HOST) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            sock.bind((host, port))
        except OSError:
            return False
    return True


def validate_local_http_path(path: str) -> str:
    if not isinstance(path, str) or not path.startswith("/") or path.startswith("//"):
        raise ValueError(f"local HTTP path must start with a single '/': {path!r}")
    return path


def route_prefix(route_key: str | None) -> str:
    if not route_key:
        return ""
    cleaned = route_key.strip("/")
    if not cleaned:
        raise ValueError("route_key must not be empty")
    return f"/r/{cleaned}"


def process_executable(pid: int) -> Path:
    system = platform.system()
    if system == "Linux":
        return Path(os.readlink(f"/proc/{pid}/exe"))
    if system == "Darwin":
        lib = ctypes.CDLL("/usr/lib/libSystem.B.dylib")
        lib.proc_pidpath.argtypes = [ctypes.c_int, ctypes.c_void_p, ctypes.c_uint32]
        lib.proc_pidpath.restype = ctypes.c_int
        buf = ctypes.create_string_buffer(4096)
        length = lib.proc_pidpath(pid, buf, len(buf))
        if length <= 0:
            raise OSError(f"proc_pidpath failed for pid {pid}")
        return Path(os.fsdecode(buf.value))
    raise RuntimeError(f"unsupported platform for process image binding: {system}")


def bind_process_image(pid: int, expected_binary: Path, *, proc: subprocess.Popen | None = None) -> dict[str, Any]:
    if proc is not None and proc.poll() is not None:
        raise RuntimeError(f"process {pid} exited early with code {proc.returncode}")
    binary = Path(expected_binary).resolve()
    if not binary.is_file():
        raise FileNotFoundError(f"expected binary does not exist: {binary}")
    actual = process_executable(pid).resolve()
    if not actual.samefile(binary):
        raise RuntimeError(f"process {pid} image mismatch: actual={actual} expected={binary}")
    digest = sha256_file(actual)
    return {
        "pid": pid,
        "executable": str(actual),
        "binary_sha256": digest,
        "bound_at_unix_ms": utc_ms(),
    }


class FirstErrorRecorder:
    """Persist the first failure without letting later cleanup errors overwrite it."""

    def __init__(self, evidence_dir: Path) -> None:
        self.evidence_dir = Path(evidence_dir)
        self.evidence_dir.mkdir(parents=True, exist_ok=True)
        self.json_path = self.evidence_dir / "first_error.json"
        self.text_path = self.evidence_dir / "first_error.txt"
        self.secondary_log = self.evidence_dir / "secondary_errors.jsonl"
        self.cleanup_log = self.evidence_dir / "cleanup_errors.jsonl"
        self.first_error: dict[str, Any] | None = None

    def record(self, stage: str, exc: BaseException, **context: Any) -> dict[str, Any]:
        tb = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
        payload = {
            "stage": stage,
            "error_type": type(exc).__name__,
            "message": str(exc),
            "traceback": tb,
            "utc_ns": time.time_ns(),
            "context": context,
        }
        if self.first_error is None:
            self.first_error = payload
            save_json(self.json_path, payload, overwrite=True)
            self.text_path.write_text(
                f"stage: {stage}\nerror: {type(exc).__name__}: {exc}\n\n{tb}",
                encoding="utf-8",
            )
            return payload
        append_event(self.secondary_log, **payload)
        return payload

    def record_cleanup_error(self, step: str, exc: BaseException, **context: Any) -> dict[str, Any]:
        tb = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
        return append_event(
            self.cleanup_log,
            step=step,
            error_type=type(exc).__name__,
            message=str(exc),
            traceback=tb,
            context=context,
        )


@contextlib.contextmanager
def capture_run(evidence_dir: Path, stage: str = "run"):
    recorder = FirstErrorRecorder(evidence_dir)
    try:
        yield recorder
    except BaseException as exc:
        recorder.record(stage, exc)
        raise


@dataclass(frozen=True)
class ExchangeResult:
    seq: int
    exchange_id: str
    method: str
    path: str
    host: str
    port: int
    status: int
    headers: list[tuple[str, str]]
    body: bytes
    request_sha256: str | None
    response_sha256: str
    meta_path: Path
    response_path: Path


class AckLedger:
    """Append-only confirmed write ledger stored as JSONL."""

    def __init__(self, path: Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._batch_seq = 0

    def record_batch(
        self,
        *,
        rows: list[tuple[dict[str, str], int, float]],
        status: int,
        exchange_id: str,
        request_sha256: str | None,
        route_key: str | None = None,
        error: str | None = None,
    ) -> dict[str, Any]:
        self._batch_seq += 1
        points = [
            {
                "labels": dict(sorted(labels.items())),
                "ts_ms": int(seconds) * 1000,
                "value": float(value),
            }
            for labels, seconds, value in rows
        ]
        entry = {
            "batch_id": self._batch_seq,
            "exchange_id": exchange_id,
            "route_key": route_key,
            "status": status,
            "acknowledged": status == 204,
            "request_sha256": request_sha256,
            "point_count": len(points),
            "points": points,
            "error": error,
        }
        append_event(self.path, **entry)
        return entry

    def load_entries(self) -> list[dict[str, Any]]:
        if not self.path.is_file():
            return []
        entries: list[dict[str, Any]] = []
        for raw_line in self.path.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line:
                continue
            entries.append(json.loads(line))
        return entries


def _series_key(labels: dict[str, str]) -> tuple[tuple[str, str], ...]:
    return tuple(sorted((str(k), str(v)) for k, v in labels.items()))


def _values_match(expected: float, actual: float, *, rel_tol: float, abs_tol: float) -> bool:
    if math.isnan(expected) or math.isnan(actual):
        return False
    return math.isclose(expected, actual, rel_tol=rel_tol, abs_tol=abs_tol)


def reconcile_ledger(
    ledger_path: Path,
    exported_rows: list[dict[str, Any]] | None,
    *,
    rel_tol: float = 1e-9,
    abs_tol: float = 1e-12,
) -> dict[str, Any]:
    """Compare acknowledged points in `ledger_path` against exported JSONL rows.

    Returns a three-state verdict (`pass`, `fail`, `missing_evidence`) so missing
    inputs are never silently reported as a passing zero-diff check.
    """
    missing_evidence: list[str] = []
    ledger_file = Path(ledger_path)
    if not ledger_file.is_file():
        missing_evidence.append(f"ledger file missing: {ledger_file}")
        return {
            "status": "missing_evidence",
            "missing_evidence": missing_evidence,
            "acknowledged_batches": 0,
            "acknowledged_points": 0,
            "exported_points": 0,
            "missing_points": 0,
            "value_mismatches": 0,
            "duplicate_points": 0,
            "unacknowledged_visible_points": 0,
            "first_diff": None,
        }

    entries: list[dict[str, Any]] = []
    for idx, raw_line in enumerate(ledger_file.read_text(encoding="utf-8").splitlines(), 1):
        line = raw_line.strip()
        if not line:
            continue
        try:
            entries.append(json.loads(line))
        except json.JSONDecodeError as exc:
            missing_evidence.append(f"ledger line {idx} invalid JSON: {exc}")

    if not entries:
        missing_evidence.append("ledger contains no batch entries")

    expected: dict[tuple[tuple[tuple[str, str], ...], int], float] = {}
    ack_batches = 0
    for idx, entry in enumerate(entries, 1):
        if not isinstance(entry, dict) or "acknowledged" not in entry or "points" not in entry:
            missing_evidence.append(f"ledger entry {idx} missing required fields")
            continue
        if not entry["acknowledged"]:
            continue
        ack_batches += 1
        for point in entry["points"]:
            if not isinstance(point, dict) or not {"labels", "ts_ms", "value"}.issubset(point):
                missing_evidence.append(f"ledger entry {idx} has malformed point")
                continue
            key = (_series_key(point["labels"]), int(point["ts_ms"]))
            expected[key] = float(point["value"])

    if ack_batches == 0 or not expected:
        missing_evidence.append("no acknowledged samples recorded in ledger")

    if exported_rows is None:
        missing_evidence.append("exported rows missing (None)")
    elif not isinstance(exported_rows, list):
        missing_evidence.append("exported rows must be a list")

    if missing_evidence:
        return {
            "status": "missing_evidence",
            "missing_evidence": missing_evidence,
            "acknowledged_batches": ack_batches,
            "acknowledged_points": len(expected),
            "exported_points": 0,
            "missing_points": 0,
            "value_mismatches": 0,
            "duplicate_points": 0,
            "unacknowledged_visible_points": 0,
            "first_diff": None,
        }

    actual: dict[tuple[tuple[tuple[str, str], ...], int], float] = {}
    duplicate_points = 0
    exported_point_count = 0
    first_diff: dict[str, Any] | None = None

    for idx, row in enumerate(exported_rows, 1):
        if (
            not isinstance(row, dict)
            or not isinstance(row.get("metric"), dict)
            or not isinstance(row.get("timestamps"), list)
            or not isinstance(row.get("values"), list)
            or len(row["timestamps"]) != len(row["values"])
        ):
            missing_evidence.append(f"exported row {idx} missing metric/timestamps/values or length mismatch")
            continue
        series_key = _series_key(row["metric"])
        for ts_ms, value in zip(row["timestamps"], row["values"]):
            exported_point_count += 1
            point_key = (series_key, int(ts_ms))
            float_val = float(value)
            if point_key in actual:
                duplicate_points += 1
                if first_diff is None:
                    first_diff = {
                        "kind": "duplicate",
                        "labels": dict(series_key),
                        "ts_ms": int(ts_ms),
                        "first_value": actual[point_key],
                        "duplicate_value": float_val,
                    }
            else:
                actual[point_key] = float_val

    if missing_evidence:
        return {
            "status": "missing_evidence",
            "missing_evidence": missing_evidence,
            "acknowledged_batches": ack_batches,
            "acknowledged_points": len(expected),
            "exported_points": exported_point_count,
            "missing_points": 0,
            "value_mismatches": 0,
            "duplicate_points": duplicate_points,
            "unacknowledged_visible_points": 0,
            "first_diff": first_diff,
        }

    missing_points = 0
    value_mismatches = 0
    for point_key, exp_val in expected.items():
        if point_key not in actual:
            missing_points += 1
            if first_diff is None:
                first_diff = {
                    "kind": "missing",
                    "labels": dict(point_key[0]),
                    "ts_ms": point_key[1],
                    "expected_value": exp_val,
                }
        elif not _values_match(exp_val, actual[point_key], rel_tol=rel_tol, abs_tol=abs_tol):
            value_mismatches += 1
            if first_diff is None:
                first_diff = {
                    "kind": "value_mismatch",
                    "labels": dict(point_key[0]),
                    "ts_ms": point_key[1],
                    "expected_value": exp_val,
                    "actual_value": actual[point_key],
                }

    unacknowledged_visible = sum(1 for key in actual if key not in expected)
    status = "fail" if (missing_points or value_mismatches or duplicate_points) else "pass"
    return {
        "status": status,
        "missing_evidence": [],
        "acknowledged_batches": ack_batches,
        "acknowledged_points": len(expected),
        "exported_points": exported_point_count,
        "missing_points": missing_points,
        "value_mismatches": value_mismatches,
        "duplicate_points": duplicate_points,
        "unacknowledged_visible_points": unacknowledged_visible,
        "first_diff": first_diff,
    }


class CaptureSession:
    """Record every HTTP and peer STATUS exchange under one evidence directory."""

    def __init__(
        self,
        evidence_dir: Path,
        *,
        host: str = DEFAULT_HOST,
        timeout: float = 10.0,
    ) -> None:
        self.evidence_dir = Path(evidence_dir)
        self.evidence_dir.mkdir(parents=True, exist_ok=True)
        self.io_dir = self.evidence_dir / "io"
        self.io_dir.mkdir(parents=True, exist_ok=True)
        self.timeline_path = self.evidence_dir / "timeline.jsonl"
        self.ledger = AckLedger(self.evidence_dir / "confirmed.jsonl")
        self.host = host
        self.timeout = timeout
        self._seq = 0

    def _next_dir(self, stage: str, kind: str) -> tuple[int, str, Path]:
        self._seq += 1
        safe_stage = "".join(ch if ch.isalnum() or ch in ("-", "_") else "_" for ch in stage)
        exchange_id = f"{self._seq:04d}-{safe_stage}-{kind}"
        target = self.io_dir / exchange_id
        target.mkdir(parents=True, exist_ok=False)
        return self._seq, exchange_id, target

    def exchange(
        self,
        *,
        stage: str,
        method: str,
        path: str,
        port: int,
        payload: bytes | None = None,
        headers: dict[str, str] | None = None,
        timeout: float | None = None,
    ) -> ExchangeResult:
        validate_local_http_path(path)
        seq, exchange_id, folder = self._next_dir(stage, "http")
        req_headers = {"Connection": "close", **(headers or {})}
        request_sha256: str | None = None
        if payload is not None:
            (folder / "request.bin").write_bytes(payload)
            request_sha256 = sha256_bytes(payload)

        meta: dict[str, Any] = {
            "seq": seq,
            "id": exchange_id,
            "stage": stage,
            "kind": "http",
            "method": method,
            "path": path,
            "host": self.host,
            "port": port,
            "request_headers": req_headers,
            "request_bytes": len(payload) if payload is not None else 0,
            "request_sha256": request_sha256,
            "start_ns": time.monotonic_ns(),
            "utc_ns": time.time_ns(),
        }
        conn = http_client.HTTPConnection(
            self.host,
            port,
            timeout=self.timeout if timeout is None else timeout,
        )
        try:
            conn.request(method, path, body=payload, headers=req_headers)
            response = conn.getresponse()
            body = response.read()
            response_headers = response.getheaders()
            response_path = folder / "response.bin"
            response_path.write_bytes(body)
            response_sha256 = sha256_bytes(body)
            meta.update(
                status=response.status,
                response_headers=response_headers,
                response_bytes=len(body),
                response_sha256=response_sha256,
            )
            return ExchangeResult(
                seq=seq,
                exchange_id=exchange_id,
                method=method,
                path=path,
                host=self.host,
                port=port,
                status=response.status,
                headers=response_headers,
                body=body,
                request_sha256=request_sha256,
                response_sha256=response_sha256,
                meta_path=folder / "meta.json",
                response_path=response_path,
            )
        except BaseException as exc:
            meta["error"] = f"{type(exc).__name__}: {exc}"
            raise
        finally:
            conn.close()
            meta["end_ns"] = time.monotonic_ns()
            meta["end_utc_ns"] = time.time_ns()
            save_json(folder / "meta.json", meta, overwrite=True)
            append_event(self.timeline_path, **meta)

    def wait_ready(
        self,
        port: int,
        *,
        timeout: float = 30.0,
        poll_interval: float = 0.1,
        proc: subprocess.Popen | None = None,
        stage: str = "ready",
    ) -> ExchangeResult:
        deadline = time.monotonic() + timeout
        last_error: str | None = None
        while time.monotonic() < deadline:
            if proc is not None and proc.poll() is not None:
                raise RuntimeError(f"process exited before ready with code {proc.returncode}")
            try:
                result = self.exchange(
                    stage=stage,
                    method="GET",
                    path="/-/ready",
                    port=port,
                    timeout=min(2.0, max(0.5, deadline - time.monotonic())),
                )
                if result.status == 200:
                    return result
                last_error = f"HTTP {result.status}"
            except (OSError, http_client.HTTPException) as exc:
                last_error = f"{type(exc).__name__}: {exc}"
            time.sleep(poll_interval)
        raise TimeoutError(f"port {port} did not become ready within {timeout}s (last={last_error})")

    def write_samples(
        self,
        port: int,
        rows: list[tuple[dict[str, str], int, float]],
        *,
        route_key: str | None = None,
        ledger: AckLedger | None = None,
        stage: str = "write",
        timeout: float | None = None,
    ) -> ExchangeResult:
        payload = write_payload(rows)
        path = f"{route_prefix(route_key)}/api/v1/write"
        target_ledger = self.ledger if ledger is None else ledger
        try:
            result = self.exchange(
                stage=stage,
                method="POST",
                path=path,
                port=port,
                payload=payload,
                headers=WRITE_HEADERS,
                timeout=timeout,
            )
        except BaseException as exc:
            target_ledger.record_batch(
                rows=rows,
                status=-1,
                exchange_id=f"{self._seq:04d}-{stage}-http",
                request_sha256=sha256_bytes(payload),
                route_key=route_key,
                error=f"{type(exc).__name__}: {exc}",
            )
            raise
        target_ledger.record_batch(
            rows=rows,
            status=result.status,
            exchange_id=result.exchange_id,
            request_sha256=result.request_sha256,
            route_key=route_key,
            error=None if result.status == 204 else result.body.decode("utf-8", errors="replace")[:200],
        )
        return result

    def query_instant(
        self,
        port: int,
        expr: str,
        *,
        eval_time: int | float | None = None,
        route_key: str | None = None,
        stage: str = "query",
        timeout: float | None = None,
    ) -> tuple[ExchangeResult, dict[str, Any] | None]:
        params: dict[str, Any] = {"query": expr}
        if eval_time is not None:
            params["time"] = eval_time
        path = f"{route_prefix(route_key)}/api/v1/query?{urlencode(params)}"
        result = self.exchange(stage=stage, method="GET", path=path, port=port, timeout=timeout)
        parsed = json.loads(result.body.decode("utf-8")) if result.status == 200 else None
        return result, parsed

    def query_range(
        self,
        port: int,
        expr: str,
        *,
        start: int | float,
        end: int | float,
        step: int | float | str,
        route_key: str | None = None,
        stage: str = "query_range",
        timeout: float | None = None,
    ) -> tuple[ExchangeResult, dict[str, Any] | None]:
        params = {"query": expr, "start": start, "end": end, "step": step}
        path = f"{route_prefix(route_key)}/api/v1/query_range?{urlencode(params)}"
        result = self.exchange(stage=stage, method="GET", path=path, port=port, timeout=timeout)
        parsed = json.loads(result.body.decode("utf-8")) if result.status == 200 else None
        return result, parsed

    def export_series(
        self,
        port: int,
        match: str,
        *,
        start: int | float | None = None,
        end: int | float | None = None,
        route_key: str | None = None,
        stage: str = "export",
        timeout: float | None = None,
    ) -> tuple[ExchangeResult, list[dict[str, Any]] | None]:
        params: dict[str, Any] = {"match[]": match}
        if start is not None:
            params["start"] = start
        if end is not None:
            params["end"] = end
        path = f"{route_prefix(route_key)}/api/v1/export?{urlencode(params)}"
        result = self.exchange(stage=stage, method="GET", path=path, port=port, timeout=timeout)
        if result.status != 200:
            return result, None
        rows = [json.loads(line) for line in result.body.decode("utf-8").splitlines() if line.strip()]
        return result, rows

    def collect_http_status(
        self,
        port: int,
        *,
        stage: str = "status",
        timeout: float | None = None,
    ) -> tuple[ExchangeResult, dict[str, Any] | None]:
        result = self.exchange(
            stage=stage,
            method="GET",
            path="/api/v1/status/cluster",
            port=port,
            timeout=timeout,
        )
        parsed = json.loads(result.body.decode("utf-8")) if result.status == 200 else None
        return result, parsed

    def collect_peer_status(
        self,
        tls_dir: Path,
        node: int,
        peer_port: int,
        *,
        stage: str = "peer_status",
        timeout: float = 2.0,
    ) -> dict[str, Any]:
        seq, exchange_id, folder = self._next_dir(stage, "peer")
        meta: dict[str, Any] = {
            "seq": seq,
            "id": exchange_id,
            "stage": stage,
            "kind": "peer",
            "node": node,
            "port": peer_port,
            "start_ns": time.monotonic_ns(),
            "utc_ns": time.time_ns(),
        }
        try:
            body = peer_status(Path(tls_dir), node, peer_port, timeout=timeout)
            save_json(folder / "body.json", body, overwrite=True)
            meta["ok"] = True
            return body
        except BaseException as exc:
            meta["ok"] = False
            meta["error"] = f"{type(exc).__name__}: {exc}"
            raise
        finally:
            meta["end_ns"] = time.monotonic_ns()
            meta["end_utc_ns"] = time.time_ns()
            save_json(folder / "meta.json", meta, overwrite=True)
            append_event(self.timeline_path, **meta)


def terminate_process(
    proc: subprocess.Popen,
    *,
    timeout: float = 15.0,
    kill_timeout: float = 5.0,
) -> dict[str, Any]:
    started = time.monotonic()
    forced_kill = False
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            forced_kill = True
            proc.kill()
            proc.wait(timeout=kill_timeout)
    return {
        "pid": proc.pid,
        "returncode": proc.returncode,
        "forced_kill": forced_kill,
        "elapsed_s": round(time.monotonic() - started, 3),
    }


def cleanup_processes(
    procs: dict[str, subprocess.Popen],
    *,
    timeout: float = 15.0,
    recorder: FirstErrorRecorder | None = None,
) -> dict[str, Any]:
    results: dict[str, Any] = {}
    for name, proc in list(procs.items()):
        try:
            results[name] = terminate_process(proc, timeout=timeout)
        except BaseException as exc:
            results[name] = {"pid": proc.pid, "error": f"{type(exc).__name__}: {exc}"}
            if recorder is not None:
                recorder.record_cleanup_error(f"stop:{name}", exc, pid=proc.pid)
    return results


def cleanup_path(path: Path, *, recorder: FirstErrorRecorder | None = None) -> bool:
    target = Path(path)
    if not target.exists():
        return True
    try:
        if target.is_dir() and not target.is_symlink():
            shutil.rmtree(target)
        else:
            target.unlink()
        return not target.exists()
    except BaseException as exc:
        if recorder is not None:
            recorder.record_cleanup_error("cleanup_path", exc, target=str(target))
        return False


class SingleNodeFixture:
    """Managed single-node `hourwing start --single-node` process with deterministic cleanup."""

    def __init__(
        self,
        binary: Path,
        work_dir: Path,
        evidence_dir: Path,
        *,
        threads: int = 2,
        tablets: int = 8,
        ready_timeout: float = 30.0,
        cleanup_work: bool = True,
        recorder: FirstErrorRecorder | None = None,
    ) -> None:
        self.binary = Path(binary).resolve()
        self.work_dir = Path(work_dir).resolve()
        self.evidence_dir = Path(evidence_dir).resolve()
        self.threads = threads
        self.tablets = tablets
        self.ready_timeout = ready_timeout
        self.cleanup_work = cleanup_work
        self.recorder = recorder or FirstErrorRecorder(self.evidence_dir)
        self.session = CaptureSession(self.evidence_dir)
        self.http_port, self.peer_port = free_ports(2)
        self.proc: subprocess.Popen | None = None
        self.log_path = self.evidence_dir / "single-node.log"
        self.cleanup_report: dict[str, Any] | None = None
        self.binding: dict[str, Any] | None = None

    def start(self) -> SingleNodeFixture:
        if not self.binary.is_file():
            raise FileNotFoundError(f"hourwing binary not found: {self.binary}")
        self.work_dir.mkdir(parents=True, exist_ok=True)
        if any(self.work_dir.iterdir()):
            raise RuntimeError(f"work_dir must be empty: {self.work_dir}")
        command = [
            str(self.binary),
            "start",
            "--single-node",
            "--dir",
            "data",
            "--listen",
            f"{DEFAULT_HOST}:{self.http_port}",
            "--peer",
            f"{DEFAULT_HOST}:{self.peer_port}",
            "--threads",
            str(self.threads),
            "--tablet-count",
            str(self.tablets),
        ]
        with self.log_path.open("ab") as log_stream:
            self.proc = subprocess.Popen(
                command,
                cwd=self.work_dir,
                stdin=subprocess.DEVNULL,
                stdout=log_stream,
                stderr=subprocess.STDOUT,
            )
        save_json(
            self.evidence_dir / "process.json",
            {
                "argv": command,
                "cwd": str(self.work_dir),
                "pid": self.proc.pid,
                "http_port": self.http_port,
                "peer_port": self.peer_port,
                "started_at_unix_ms": utc_ms(),
            },
            overwrite=True,
        )
        self.binding = bind_process_image(self.proc.pid, self.binary, proc=self.proc)
        save_json(self.evidence_dir / "binding.json", self.binding, overwrite=True)
        self.session.wait_ready(self.http_port, timeout=self.ready_timeout, proc=self.proc)
        return self

    def close(self) -> dict[str, Any]:
        proc_results: dict[str, Any] = {}
        if self.proc is not None:
            proc_results = cleanup_processes({"single-node": self.proc}, recorder=self.recorder)
            self.proc = None

        http_free = is_port_free(self.http_port)
        peer_free = is_port_free(self.peer_port)
        work_removed = cleanup_path(self.work_dir, recorder=self.recorder) if self.cleanup_work else False
        report = {
            "processes": proc_results,
            "ports_released": {
                "http_port": self.http_port,
                "http_free": http_free,
                "peer_port": self.peer_port,
                "peer_free": peer_free,
            },
            "work_dir": str(self.work_dir),
            "work_removed": work_removed,
            "cleanup_at_unix_ms": utc_ms(),
        }
        self.cleanup_report = report
        save_json(self.evidence_dir / "cleanup.json", report, overwrite=True)
        return report

    def __enter__(self) -> SingleNodeFixture:
        try:
            return self.start()
        except BaseException as exc:
            self.recorder.record("fixture.start", exc)
            self.close()
            raise

    def __exit__(self, exc_type, exc, tb) -> None:
        if exc is not None:
            self.recorder.record("fixture.body", exc)
        self.close()
