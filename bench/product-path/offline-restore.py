#!/usr/bin/env python3
"""Exercise a real offline backup, checksum-pinned restore and fresh writes on loopback."""

import argparse
from contextlib import contextmanager, ExitStack
import importlib.util
import json
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace

BENCH = Path(__file__).resolve().parent
BACKUP = BENCH.parents[1] / "tools" / "backup" / "offline.py"
spec = importlib.util.spec_from_file_location("online", BENCH / "online-scale.py")
online = importlib.util.module_from_spec(spec)
spec.loader.exec_module(online)


def listeners():
    for _ in range(100):
        first = 12500 + secrets.randbelow(16000)
        try:
            with ExitStack() as stack:
                for port in range(first, first + 7):
                    listener = stack.enter_context(socket.socket())
                    listener.bind(("127.0.0.1", port))
                return first, first + 1
        except OSError:
            continue
    raise RuntimeError("cannot reserve local ports")


@contextmanager
def serving(binary, folder, port, peer, count, fresh):
    command = [binary, "start", "--dir", folder]
    if fresh:
        command.extend(["--listen", f"127.0.0.1:{port}", "--peer", f"127.0.0.1:{peer}",
                        "--memory-budget-mib", "896", "--wide-tenant", "large"])
    with (folder.parent / "supervisor.log").open("a") as log:
        proc = subprocess.Popen(command, stdout=log, stderr=log)
    try:
        end = time.monotonic() + 80
        while time.monotonic() < end:
            if proc.poll() is not None:
                raise RuntimeError("managed supervisor exited before ready")
            try:
                code, body = online.latency.get(port, "/api/v1/status/cluster", timeout=3)
                if code == 200 and online.ready(json.loads(body)["data"], 3 if fresh else count):
                    break
            except OSError:
                pass
            time.sleep(0.25)
        else:
            raise RuntimeError("managed cluster not ready")
        yield
    finally:
        if proc.poll() is None:
            proc.terminate()
        if proc.wait(timeout=60):
            raise RuntimeError("managed supervisor did not stop cleanly")


def reconcile(port, folder, count, series, start, waves):
    points = online.verify_history(port, series, start, waves)
    code, body = online.latency.get(port, "/api/v1/status/cluster", timeout=5)
    if code != 200 or not online.ready(info := json.loads(body)["data"], count):
        raise RuntimeError("expected full coverage")
    group = SimpleNamespace(work=folder.parent,
                            procs={node["node_id"]: SimpleNamespace(pid=node["pid"])
                                   for node in info["nodes"]})
    pairs = online.verify_replicas(group, info)
    print("reconciled", points, "points across", pairs, "pairs", flush=True)


def run(binary, root, count, series):
    port, peer = listeners()
    live, bundle, restored = root / "source", root / "backup", root / "restored"
    command = [sys.executable, "-B", str(BACKUP)]
    create = command + ["create", "--dir", live, "--backup", bundle, "--stopped"]
    start = int(time.time()) - 900
    mixed = online.mixed
    mixed.STEP = 5
    prefixes = list(mixed.batches(series, start, min(series, 5000)))
    (root / "layout.json").write_text(json.dumps({"peer": {str(i): peer+i-1 for i in range(1, count+1)}}))
    tls = root / "tls"
    tls.symlink_to(live / "state" / "tls", target_is_directory=True)

    def append(wave):
        for prefix in prefixes:
            mixed.write(port, prefix, mixed.sample(wave, start), time.monotonic())

    with serving(binary, live, port, peer, count, True):
        refused = subprocess.run(create, capture_output=True)
        if refused.returncode == 0 or b"lock busy" not in refused.stderr or bundle.exists():
            raise RuntimeError("offline backup failed to exclude a running supervisor")
        append(0)
        for node in range(4, count + 1):
            subprocess.run([binary, "join", "--cluster", live, "--node", str(node)], check=True, timeout=100)
        append(1)
        reconcile(port, live, count, series, start, 2)
    receipt = subprocess.check_output(create, text=True)
    print(receipt.strip(), flush=True)
    pinned = ["--backup", bundle, "--sha256", receipt.split("sha256=")[1].strip()]
    subprocess.run(command + ["verify", *pinned], check=True)
    subprocess.run(command + ["restore", "--stopped", "--dir", restored, *pinned], check=True)
    tls.unlink()
    tls.symlink_to(restored / "state" / "tls", target_is_directory=True)
    with serving(binary, restored, port, peer, count, False):
        reconcile(port, restored, count, series, start, 2)
        append(2)
        reconcile(port, restored, count, series, start, 3)
    with serving(binary, restored, port, peer, count, False):
        reconcile(port, restored, count, series, start, 3)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--nodes", type=int, default=3, choices=range(3, 7))
    parser.add_argument("--series", type=int, default=10000)
    args = parser.parse_args()
    if not __debug__ or args.series < 20 or args.series % 20:
        parser.error("enable assertions and use a positive multiple of 20 for --series")
    with tempfile.TemporaryDirectory(prefix="hw-restore-") as scratch:
        run(args.binary.resolve(strict=True), Path(scratch), args.nodes, args.series)
