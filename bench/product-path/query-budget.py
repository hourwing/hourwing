#!/usr/bin/env python3
"""Exercise admission, cleanup, a subsequent RF=2 write and exact reads under a small byte budget."""

import argparse
import importlib.util
import json
from pathlib import Path
import tempfile
import time
from urllib.parse import urlencode

spec = importlib.util.spec_from_file_location("online", Path(__file__).with_name("online-scale.py"))
online = importlib.util.module_from_spec(spec)
spec.loader.exec_module(online)
mixed, latency = online.mixed, online.latency
mixed.STEP = 5
SERIES = 20_000


def counters(port):
    metrics = latency.metrics(port)
    return {name: int(metrics["hourwing_memory_query_" + name]) for name in
            ("limit_bytes", "retained_bytes", "peak_bytes", "rejections_total")}


def check_idle(ports):
    deadline = time.monotonic() + 5
    while True:
        stats = [counters(port) for port in ports]
        if not any(node["retained_bytes"] for node in stats):
            break
        if time.monotonic() > deadline:
            raise RuntimeError(f"retained bytes leaked after response completion: {stats}")
        time.sleep(0.05)
    for node in stats:
        if node["limit_bytes"] != 4 << 20 or node["peak_bytes"] > node["limit_bytes"]:
            raise RuntimeError(f"bad query accounting: {stats}")
    return stats


def run(cluster):
    start = int(time.time()) - 3600
    ports = list(cluster.http.values())
    chunks = list(mixed.batches(SERIES, start, 1000))

    def write(wave):
        for labels in chunks:
            mixed.write(ports[wave], labels, mixed.sample(wave, start), time.monotonic())

    write(0)
    write(1)
    check_idle(ports)
    path = mixed.API + "/query?" + urlencode({"query": "dashboard_requests_total", "time": start + 5})
    for port in ports:
        code, body = latency.get(port, path, timeout=15)
        if code != 503 or json.loads(body).get("errorType") != "query_memory":
            raise RuntimeError(f"expected typed admission rejection, got HTTP {code} {body[:140]!r}")
        check_idle(ports)
    write(2)
    for port in ports:
        for query in ("single", "instance", "range"):
            _, _, error = mixed.read(port, SERIES, start, 2, query, time.monotonic())
            if error:
                raise RuntimeError(f"small read failed after admission rejection: {error}")
    points = online.verify_history(ports[0], SERIES, start, 3)
    pairs = online.verify_replicas(cluster, online.status(cluster))
    stats = check_idle(ports)
    if sum(node["rejections_total"] for node in stats) < len(ports):
        raise RuntimeError(f"missing rejection metrics: {stats}")
    print(json.dumps(dict(points=points, pairs=pairs, nodes=stats)))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="hw-query-budget-") as scratch:
        root = Path(scratch)
        latency.Cluster.create(root, tablets=64, route_key_shared_k={"large": 32})
        cluster = latency.Cluster(root, args.binary.resolve(strict=True), 2,
                                  server_args=["--memory-budget-mib", "16"])
        try:
            cluster.start(True, "fresh")
            run(cluster)
        finally:
            cluster.stop()
