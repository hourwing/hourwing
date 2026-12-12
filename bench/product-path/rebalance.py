#!/usr/bin/env python3
"""Check RF=2, actual disk watermarks, balance and exact history after rolling restarts."""

import argparse
import importlib.util
import math
import tempfile
import time
from pathlib import Path

spec = importlib.util.spec_from_file_location("online", Path(__file__).with_name("online-scale.py"))
online = importlib.util.module_from_spec(spec)
spec.loader.exec_module(online)
mixed = online.mixed


def wait_balanced(cluster, count, timeout):
    started = time.monotonic()
    last = None
    while time.monotonic() < started + timeout:
        try:
            state = online.status(cluster)
        except (OSError, RuntimeError):
            time.sleep(0.4)
            continue
        pairs = state["tablets"]
        layout = [[sum(tablet[role + "_node"] == node for tablet in pairs)
                   for node in range(1, count + 1)] for role in ("primary", "secondary")]
        if layout != last:
            print(f"after {time.monotonic() - started:.2f}s primary/secondary {layout}", flush=True)
            last = layout
        if online.ready(state, count) and all(max(row) - min(row) <= 1 for row in layout):
            print("verified pairs", online.verify_replicas(cluster, state), flush=True)
            return
        time.sleep(0.4)
    raise RuntimeError(f"did not restore even RF=2 placement in {timeout}s: {last}")


def run(args, root):
    latency = online.latency
    latency.Cluster.create(root, node_count=args.nodes, tablets=64, route_key_shared_k={"large": 32})
    cluster = latency.Cluster(root, args.binary.resolve(), 2)
    series = 10000
    start = int(time.time()) - 3600
    chunks = list(mixed.batches(series, start, 2000))

    def wave(index):
        for prefixes in chunks:
            mixed.write(cluster.http[1], prefixes, mixed.sample(index, start), time.monotonic())
        print("verified points", online.verify_history(cluster.http[1], series, start, index + 1),
              flush=True)

    try:
        cluster.start(True, "initial")
        wave(0)
        wait_balanced(cluster, args.nodes, args.timeout)
        for index in range(args.restarts):
            node = (args.nodes - index % args.nodes)
            print("restart", node, flush=True)
            proc = cluster.procs[node]
            proc.terminate()
            if proc.wait(timeout=30) != 0:
                raise RuntimeError("node exited uncleanly")
            time.sleep(args.down)
            cluster.launch(False, f"restart-{index}", nodes=[node])
            cluster.wait_ready(timeout_s=60)
            wait_balanced(cluster, args.nodes, args.timeout)
            wave(index + 1)
    finally:
        cluster.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--nodes", type=int, choices=range(3, 7), default=3)
    parser.add_argument("--restarts", type=int, default=3)
    parser.add_argument("--down", type=float, default=0,
                        help="seconds between a clean exit and restarting the same disk")
    parser.add_argument("--timeout", type=int, default=120)
    options = parser.parse_args()
    if not math.isfinite(options.down) or options.down < 0 or options.restarts <= 0 or options.timeout <= 0:
        parser.error("down must be finite and nonnegative, restarts and timeout must be positive")
    with tempfile.TemporaryDirectory(prefix="rebalance-") as directory:
        run(options, Path(directory))
