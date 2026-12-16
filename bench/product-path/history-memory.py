#!/usr/bin/env python3
"""Compare single-node RSS for fixed IDs, backfill and active churn. See churn.md."""

import argparse
import hashlib
import itertools
import json
import math
import runpy
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from ipaddress import IPv4Address
from pathlib import Path
from urllib.parse import urlencode
from wire import write_payload

single = runpy.run_path(str(Path(__file__).with_name("single-node.py")))
LOOPBACK = IPv4Address(socket.INADDR_LOOPBACK)


def guard():
    if (
        sys.platform == "darwin"
        and subprocess.check_output(
            ["sysctl", "-n", "kern.memorystatus_vm_pressure_level"], text=True
        ).strip()
        != "1"
    ):
        raise RuntimeError("host memory pressure, stopped")
    if shutil.disk_usage(tempfile.gettempdir()).free < 6 * 2**30:
        raise RuntimeError("scratch space below 6 GiB, stopped")


def digest(p):
    with p.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def labels(i):
    return {"__name__": "hw_generation", "id": str(i), "pod": str(i // 8)}


class WriteSampler:
    """Collect server RSS while the client writes, excluding later queries."""

    def __init__(self, pid):
        import psutil

        self.process = psutil.Process(pid)
        self.stop = threading.Event()
        self.lock = threading.Lock()
        self.readings = []
        self.thread = threading.Thread(target=self.collect)
        self.thread.start()

    def collect(self):
        while not self.stop.wait(0.010):
            with self.lock:
                self.readings.append((time.monotonic(), self.rss()))

    def rss(self):
        return self.process.memory_info().rss // 1024

    def window(self):
        with self.lock:
            if not self.thread.is_alive():
                raise RuntimeError("RSS sampling stopped during writes")
            readings, self.readings = self.readings, []
            readings.append((time.monotonic(), self.rss()))
        values = sorted(rss for _, rss in readings)
        return {
            "write_samples": len(values),
            "write_p50_kib": statistics.median(values),
            "write_p99_kib": values[math.ceil(0.99 * len(values)) - 1],
            "write_max_kib": values[-1],
            "write_trace": [[round(t * 1000), rss] for t, rss in readings],
        }

    def close(self):
        self.stop.set()
        self.thread.join()


def run(binary, mode, rounds, start, continuous=False, tenants=2):
    scopes = ["acme:checkout", "other:checkout", "north:checkout", "west:checkout"][
        :tenants
    ]
    series = 2048 // len(scopes)
    rec = {
        "rounds": rounds,
        "tenants": len(scopes),
        "mode": mode,
        "binary_sha256": digest(binary),
        "checkpoints": [],
    }
    with tempfile.TemporaryDirectory(prefix="hourwing-label-memory-") as td:
        guard()
        port, peer = single["free_ports"](2)
        server = single["Server"](
            binary,
            Path(td),
            [
                "start",
                "--single-node",
                "--dir",
                "data",
                "--listen",
                f"{LOOPBACK}:{port}",
                "--peer",
                f"{LOOPBACK}:{peer}",
                "--threads",
                "1",
                "--tablet-count",
                "2",
                "--memory-budget-mib",
                "512",
            ],
            port,
        )

        def call(path, data=None):
            code, body = single["call"](
                port, "GET" if data is None else "POST", path, data, timeout=30
            )
            assert code == (200 if data is None else 204), (code, body[:200])
            return body

        def rss():
            return int(
                subprocess.check_output(
                    ["ps", "-o", "rss=", "-p", str(server.proc.pid)], text=True
                ).strip()
            )

        latency = []

        def at(i, r):
            return start + r - (10800 if i >= series and mode != "recent" else 0)

        def metrics():
            return {
                x.split()[0]: int(float(x.split()[1]))
                for x in call("/metrics").decode().splitlines()
                if "{" not in x
                and x.startswith(
                    (
                        "hourwing_active_series",
                        "hourwing_label_",
                        "hourwing_series_",
                        "hourwing_identity_",
                        "hourwing_storage_",
                        "hourwing_part_pages",
                        "hourwing_tablet_maintenance_pending",
                        "hourwing_cardinality_",
                    )
                )
            }

        def query_checkpoint(r):
            for idx, scope in enumerate(scopes):
                for x in [0, 1, r]:
                    guard()
                    when = r if x == 0 else x
                    pod = (int(x > 0) if mode == "fixed" else x) * series // 8
                    query = 'hw_generation{pod="' + str(pod) + '"}'
                    data = json.loads(
                        call(
                            "/r/"
                            + scope
                            + "/api/v1/query?"
                            + urlencode({"query": query, "time": at(pod * 8, when)})
                        )
                    )
                    assert data["status"] == "success"
                    rows = data["data"]["result"]
                    assert len(rows) == 8
                    assert all(
                        s["metric"] == labels(int(s["metric"]["id"])) for s in rows
                    )
                    assert {
                        int(s["metric"]["id"]): float(s["value"][1]) for s in rows
                    } == {
                        i: idx * 10000000000 + when * 3000000 + i
                        for i in range(pod * 8, pod * 8 + 8)
                    }

        def idle_rss():
            time.sleep(2)
            samples = []
            for j in range(3):
                guard()
                samples.append(rss())
                if j < 2:
                    time.sleep(0.25)
            return samples

        sampler = None
        server.start()
        try:
            server.wait_ready(50)
            if continuous:
                sampler = WriteSampler(server.proc.pid)
            elapsed = 0
            tic = time.monotonic()
            for r in range(1, rounds + 1):
                new = 1 if mode == "fixed" else r
                for idx, scope in enumerate(scopes):
                    guard()
                    ids = itertools.chain(
                        range(series), range(new * series, (new + 1) * series)
                    )
                    data = write_payload(
                        (labels(i), at(i, r), idx * 10000000000 + r * 3000000 + i)
                        for i in ids
                    )
                    then = time.monotonic()
                    call("/r/" + scope + "/api/v1/write", data)
                    latency.append((time.monotonic() - then) * 1000)
                if r not in [16, 64, rounds] and r % 128:
                    continue
                elapsed += time.monotonic() - tic
                busy = sampler.rss() if sampler else rss()
                window = {}
                if sampler:
                    window = sampler.window()
                    samples = [busy]
                else:
                    query_checkpoint(r)
                    samples = idle_rss()
                m = metrics()
                unique = (new + 1) * series * len(scopes)
                assert m["hourwing_series_directory_entries"] >= unique
                assert m["hourwing_active_series"] >= (
                    unique if mode == "recent" else 2048
                )
                if mode != "recent":
                    assert m["hourwing_active_series"] < 4096
                info = {
                    "round": r,
                    "unique": unique,
                    "rss_kib": statistics.median(samples),
                    "samples_kib": samples,
                    "busy_kib": busy,
                    "points_per_sec": round(r * 4096 / elapsed),
                    "p99_ms": round(
                        sorted(latency)[math.ceil(0.99 * len(latency)) - 1], 3
                    ),
                    **window,
                    **m,
                }
                rec["checkpoints"].append(info)
                print(
                    mode,
                    r,
                    "RSS",
                    round(info["rss_kib"] / 1024, 2),
                    "write p50/max",
                    round(window.get("write_p50_kib", busy) / 1024, 2),
                    round(window.get("write_max_kib", busy) / 1024, 2),
                    "active",
                    m["hourwing_active_series"],
                    "MiB",
                    *(
                        round(m.get("hourwing_" + k, 0) / 2**20, 2)
                        for k in [
                            "identity_touched_bytes",
                            "identity_heap_buffer_bytes",
                            "identity_filter_bytes",
                            "label_index_heap_bytes",
                            "series_bounds_heap_bytes",
                            "part_pages_cache_bytes",
                            "cardinality_buffer_bytes",
                        ]
                    ),
                    "pps",
                    info["points_per_sec"],
                    "p99",
                    info["p99_ms"],
                    flush=True,
                )
                tic = time.monotonic()
            if sampler:
                sampler.close()
                sampler = None
                for checkpoint in rec["checkpoints"]:
                    query_checkpoint(checkpoint["round"])
                rec["post_query_samples_kib"] = idle_rss()
                rec["post_query_metrics"] = metrics()
        finally:
            if sampler:
                sampler.close()
            if server.proc.poll() is None:
                assert server.stop(signal.SIGTERM, 40)[0] == 0
    rec["request_count"] = len(latency)
    rec["queries_checked"] = len(rec["checkpoints"]) * 3 * len(scopes)
    return rec


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("mode", choices=("fixed", "history", "recent"))
    parser.add_argument("out", type=Path)
    parser.add_argument("rounds", type=int, nargs="?", default=768)
    parser.add_argument(
        "--tenants",
        type=int,
        choices=(2, 4),
        default=2,
        help="divide the same 4,096 samples per round across tenants",
    )
    parser.add_argument(
        "--continuous",
        action="store_true",
        help="sample RSS throughout writes and defer reads until the end (requires psutil)",
    )
    args = parser.parse_args()
    if not __debug__:
        parser.error("the probe requires assertions to check responses")
    if not 1 <= args.rounds <= 4096:
        parser.error("use 1..4096 rounds to keep recent series in the two-hour window")
    if args.out.exists():
        parser.error("choose a new output file")
    result = run(
        args.binary.resolve(),
        args.mode,
        args.rounds,
        int(time.time()) - args.rounds - 60,
        args.continuous,
        args.tenants,
    )
    with args.out.open("x") as f:
        json.dump(result, f, indent=2)
        f.write("\n")


if __name__ == "__main__":
    main()
