#!/usr/bin/env python3
"""Canonical functional capture facade backed by `bench/product-path/capture_common.py`."""

from __future__ import annotations

from pathlib import Path
import sys

_BENCH_PRODUCT_PATH = Path(__file__).resolve().parents[2] / "bench" / "product-path"
if str(_BENCH_PRODUCT_PATH) not in sys.path:
    sys.path.insert(0, str(_BENCH_PRODUCT_PATH))

from capture_common import (  # noqa: E402
    DEFAULT_HOST,
    AckLedger,
    CaptureSession,
    ExchangeResult,
    FirstErrorRecorder,
    SingleNodeFixture,
    append_event,
    bind_process_image,
    capture_run,
    cleanup_path,
    cleanup_processes,
    free_ports,
    is_port_free,
    process_executable,
    reconcile_ledger,
    route_prefix,
    save_json,
    sha256_bytes,
    sha256_file,
    terminate_process,
    utc_ms,
    validate_local_http_path,
)

__all__ = [
    "DEFAULT_HOST",
    "AckLedger",
    "CaptureSession",
    "ExchangeResult",
    "FirstErrorRecorder",
    "SingleNodeFixture",
    "append_event",
    "bind_process_image",
    "capture_run",
    "cleanup_path",
    "cleanup_processes",
    "free_ports",
    "is_port_free",
    "process_executable",
    "reconcile_ledger",
    "route_prefix",
    "save_json",
    "sha256_bytes",
    "sha256_file",
    "terminate_process",
    "utc_ms",
    "validate_local_http_path",
]
