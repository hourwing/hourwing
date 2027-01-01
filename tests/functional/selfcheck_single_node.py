#!/usr/bin/env python3
"""Local single-node pre-flight self-check for the shared capture library.

Exercises process launch, binary image binding, readiness polling, remote write,
confirmed write ledger, instant query, export reconciliation, cluster status
capture, first-error persistence drill, graceful shutdown, and workdir cleanup.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
import tempfile
import time
from typing import Any

FUNC_DIR = Path(__file__).resolve().parent
if str(FUNC_DIR) not in sys.path:
    sys.path.insert(0, str(FUNC_DIR))

import capture

METRIC = "hw_capture_selfcheck_sample"


def _exercise_first_error_drill(drill_dir: Path) -> dict[str, Any]:
    """Verify FirstErrorRecorder persists the first error and never overwrites it."""
    recorder = capture.FirstErrorRecorder(drill_dir)
    session = capture.CaptureSession(drill_dir, timeout=1.0)
    closed_port = capture.free_ports(1)[0]

    first_caught = False
    try:
        session.exchange(stage="drill_refused", method="GET", path="/-/ready", port=closed_port)
    except BaseException as exc:
        first_caught = True
        recorder.record("drill_refused", exc, port=closed_port)

    if not first_caught:
        raise RuntimeError(f"expected connection error on closed port {closed_port}")

    # Emit a secondary error and a cleanup error to prove first_error.* stays immutable.
    recorder.record("drill_secondary", RuntimeError("secondary drill error"))
    recorder.record_cleanup_error("drill_cleanup", OSError("cleanup drill error"))

    saved = json.loads(recorder.json_path.read_text(encoding="utf-8"))
    if saved["stage"] != "drill_refused":
        raise RuntimeError(f"first_error overwritten: {saved['stage']}")
    if not recorder.text_path.is_file() or not recorder.secondary_log.is_file() or not recorder.cleanup_log.is_file():
        raise RuntimeError("first-error drill missing expected artifacts")

    return {
        "passed": True,
        "first_error_json": str(recorder.json_path),
        "first_error_txt": str(recorder.text_path),
        "first_error_type": saved["error_type"],
        "secondary_errors": len(recorder.secondary_log.read_text(encoding="utf-8").splitlines()),
        "cleanup_errors": len(recorder.cleanup_log.read_text(encoding="utf-8").splitlines()),
    }


def run_selfcheck(
    *,
    binary: Path,
    evidence_dir: Path,
    threads: int = 2,
    tablets: int = 8,
    samples: int = 6,
    ready_timeout: float = 30.0,
    keep_work: bool = False,
) -> dict[str, Any]:
    if samples < 2:
        raise ValueError("samples must be at least 2")

    ev_dir = Path(evidence_dir).resolve()
    if ev_dir.exists() and any(ev_dir.iterdir()):
        raise RuntimeError(f"evidence_dir must be empty or non-existent: {ev_dir}")
    ev_dir.mkdir(parents=True, exist_ok=True)

    recorder = capture.FirstErrorRecorder(ev_dir)
    work_dir = Path(tempfile.mkdtemp(prefix="hw-selfcheck-work-"))
    fixture = capture.SingleNodeFixture(
        binary=binary,
        work_dir=work_dir,
        evidence_dir=ev_dir,
        threads=threads,
        tablets=tablets,
        ready_timeout=ready_timeout,
        cleanup_work=not keep_work,
        recorder=recorder,
    )

    base_s = int(time.time()) - 120
    midpoint = samples // 2
    batch_1 = [
        ({"__name__": METRIC, "job": "selfcheck", "slot": str(idx)}, base_s + idx, float(idx + 1))
        for idx in range(midpoint)
    ]
    batch_2 = [
        ({"__name__": METRIC, "job": "selfcheck", "slot": str(idx)}, base_s + idx, float(idx + 1))
        for idx in range(midpoint, samples)
    ]

    try:
        with fixture:
            session = fixture.session
            port = fixture.http_port

            w1 = session.write_samples(port, batch_1, stage="write_batch_1")
            if w1.status != 204:
                raise RuntimeError(f"write_batch_1 failed with HTTP {w1.status}")
            w2 = session.write_samples(port, batch_2, stage="write_batch_2")
            if w2.status != 204:
                raise RuntimeError(f"write_batch_2 failed with HTTP {w2.status}")

            q_res, q_doc = session.query_instant(
                port,
                f'count({METRIC}{{job="selfcheck"}})',
                eval_time=base_s + samples,
                stage="query_instant",
            )
            if q_res.status != 200 or not q_doc or q_doc.get("status") != "success":
                raise RuntimeError(f"query_instant failed: status={q_res.status}")

            ex_res, exported = session.export_series(port, f'{METRIC}{{job="selfcheck"}}', stage="export")
            if ex_res.status != 200 or exported is None:
                raise RuntimeError(f"export_series failed: status={ex_res.status}")

            reconcile = capture.reconcile_ledger(session.ledger.path, exported)
            if reconcile["status"] != "pass":
                raise RuntimeError(f"ledger reconciliation did not pass: {reconcile}")

            st_res, st_doc = session.collect_http_status(port, stage="status")
            if st_res.status != 200 or not st_doc:
                raise RuntimeError(f"collect_http_status failed: status={st_res.status}")
            st_data = st_doc.get("data", {})
            if st_data.get("replication_factor") != 1:
                raise RuntimeError(f"expected single-node replication_factor=1, got {st_data.get('replication_factor')}")
            if len(st_data.get("tablets", [])) != tablets:
                raise RuntimeError(f"expected {tablets} tablets, got {len(st_data.get('tablets', []))}")

        cleanup = fixture.cleanup_report or {}
        proc_rc = cleanup.get("processes", {}).get("single-node", {}).get("returncode")
        if proc_rc != 0:
            raise RuntimeError(f"single-node process did not exit cleanly (rc={proc_rc})")
        ports = cleanup.get("ports_released", {})
        if not (ports.get("http_free") and ports.get("peer_free")):
            raise RuntimeError(f"ports not released after cleanup: {ports}")
        if not keep_work and (not cleanup.get("work_removed") or work_dir.exists()):
            raise RuntimeError(f"work_dir not removed after cleanup: {work_dir}")

        drill = _exercise_first_error_drill(ev_dir / "first-error-drill")

        summary = {
            "status": "pass",
            "binary": str(Path(binary).resolve()),
            "binding": fixture.binding,
            "write_batches": [w1.exchange_id, w2.exchange_id],
            "query_instant": {"exchange_id": q_res.exchange_id, "result": q_doc.get("data", {}).get("result")},
            "reconcile": reconcile,
            "cluster_status": {
                "exchange_id": st_res.exchange_id,
                "replication_factor": st_data.get("replication_factor"),
                "tablets": len(st_data.get("tablets", [])),
            },
            "first_error_drill": drill,
            "cleanup": cleanup,
        }
        capture.save_json(ev_dir / "summary.json", summary, overwrite=True)
        (ev_dir / "exit_code.txt").write_text("0\n", encoding="utf-8")
        return summary
    except BaseException as exc:
        recorder.record("selfcheck", exc)
        (ev_dir / "exit_code.txt").write_text("1\n", encoding="utf-8")
        raise


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--binary", required=True, type=Path, help="Path to the hourwing binary")
    parser.add_argument("--evidence-dir", required=True, type=Path, help="Empty or new output directory")
    parser.add_argument("--threads", type=int, default=2)
    parser.add_argument("--tablets", type=int, default=8)
    parser.add_argument("--samples", type=int, default=6)
    parser.add_argument("--ready-timeout", type=float, default=30.0)
    parser.add_argument("--keep-work", action="store_true", help="Keep temporary node work directory")
    args = parser.parse_args(argv)

    summary = run_selfcheck(
        binary=args.binary,
        evidence_dir=args.evidence_dir,
        threads=args.threads,
        tablets=args.tablets,
        samples=args.samples,
        ready_timeout=args.ready_timeout,
        keep_work=args.keep_work,
    )
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
