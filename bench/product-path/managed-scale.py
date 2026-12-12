#!/usr/bin/env python3
"""Exercise the managed start/join commands, fixed counters and rotating IDs after every join."""

import argparse
import concurrent.futures
import hashlib
import http.client
import importlib.util
import json
import pathlib
import secrets
import socket
import subprocess
import sys
import tempfile
import time
import types
from urllib.parse import urlencode


def open_port(port=0):
    sock = socket.socket()
    sock.bind(("127.0.0.1", port))
    return sock


def wait_for(label, fn):
    deadline = time.monotonic() + 40
    while time.monotonic() < deadline:
        if parent.poll() is not None:
            raise RuntimeError(log.read_text()[-600:])
        try:
            result = fn()
            if result:
                return result
        except (ValueError, OSError, http.client.HTTPException):
            pass
        time.sleep(0.1)
    raise RuntimeError(label + " " + log.read_text()[-600:])


def get(path):
    client = http.client.HTTPConnection("127.0.0.1", port, timeout=4)
    try:
        client.request("GET", path)
        message = client.getresponse()
        if message.status == 200:
            return json.loads(message.read())["data"]
        raise ValueError(message.status)
    finally:
        client.close()


def children():
    return [node["pid"] for node in get("/api/v1/status/cluster")["nodes"]]


if not __debug__:
    raise RuntimeError("Enable Python assertions for this verification probe")
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("binary", type=pathlib.Path)
parser.add_argument("--series", type=int, choices=(20000, 200000), default=200000)
parser.add_argument("--out", type=pathlib.Path)
args = parser.parse_args()
temporary = tempfile.TemporaryDirectory(prefix="managed-hourwing-")
folder = temporary.name
log = pathlib.Path(folder) / "launcher.log"
with open_port() as http_socket:
    port = http_socket.getsockname()[1]
    for retry in range(100):
        sockets = []
        try:
            # Later listeners are not bound until the join. Avoid the common
            # ephemeral ranges used by the benchmark's own outbound connections.
            sockets.append(open_port(12000 + secrets.randbelow(17000)))
            base = sockets[0].getsockname()[1]
            sockets.extend(open_port(base + i) for i in range(1, 6))
            break
        except OSError:
            pass
        finally:
            for sock in sockets:
                sock.close()
    else:
        raise ValueError("no unused ports")
bench = pathlib.Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("liveprobe", bench / "online-scale.py")
probe = importlib.util.module_from_spec(spec)
spec.loader.exec_module(probe)
mixed = probe.mixed
mixed.STEP = 5
series = args.series
changing = 1000
binary = str(args.binary.resolve(strict=True))
report = dict(binary_sha256=hashlib.sha256(args.binary.read_bytes()).hexdigest(), series=series,
              rotating_per_wave=changing, batch=series//10, period_s=5, snapshots=[], joins=[])
folder = pathlib.Path(folder).resolve()
print("fixed series", series, "per batch", series // 10, "new per wave", changing, flush=True)
route = "/api/v1/status/cluster"
(folder / "layout.json").write_text(json.dumps({"peer": {str(n): base + n - 1 for n in range(1, 7)}}))
(folder / "tls").symlink_to(folder / "hourwing-data" / "state" / "tls", target_is_directory=True)


def launch(first):
    args = [binary, "start"]
    if first:
        args += ["--listen", f"127.0.0.1:{port}", "--peer", f"127.0.0.1:{base}", "--wide-tenant", "large"]
    with log.open("a") as writer:
        return subprocess.Popen(args, cwd=folder, stdout=writer, stderr=writer)


def verify(count):
    state = get(route)
    assert probe.ready(state, count)
    processes = {n["node_id"]: types.SimpleNamespace(pid=n["pid"]) for n in state["nodes"]}
    group = types.SimpleNamespace(work=folder, procs=processes)
    for read_only_attempt in range(16):
        try:
            checked = probe.verify_replicas(group, state)
            break
        except RuntimeError as e:
            if read_only_attempt == 15 or not any(
                word in str(e) for word in ["watermarks", "uncommitted write"]
            ):
                raise
            print("recheck moving disk watermarks", str(e)[:85])
            time.sleep(0.1)
            state = get(route)
            assert probe.ready(state, count)
    print(
        "verified pairs",
        checked,
        "members",
        count,
        "primaries",
        [n["primary_tablets"] for n in state["nodes"]],
    )
    ordered = sorted(state["nodes"], key=lambda node: node["node_id"])
    active = [node["active_series"] for node in ordered]
    assert all(value > 0 for value in active), active
    rss = [round(n["rss_bytes"] / 2**20, 1) if n.get("rss_bytes") else None for n in ordered]
    if sys.platform == "darwin" and None in rss:
        pids = ",".join(str(int(node["pid"])) for node in ordered)
        lines = subprocess.check_output(["ps", "-p", pids, "-o", "pid=,rss="], text=True).splitlines()
        resident = {int(pid): round(int(kib) / 1024, 1) for pid, kib in (line.split() for line in lines)}
        rss = [resident[node["pid"]] for node in ordered]
    print("active series", active, "storage rss MiB", rss)
    peer_ports = json.loads((folder / "layout.json").read_text())["peer"]
    pressure = [
        probe.peer_status(folder / "tls", n["node_id"], peer_ports[str(n["node_id"])])["storage"].get(
            "latency", {}
        )
        for n in ordered
    ]
    slow = [d.get("slow_syncs") for d in pressure]
    maxima = {k: round(max(d["max_ms"][k] for d in pressure), 2) for k in pressure[0].get("max_ms", {})}
    print("slow_syncs", slow)
    print("stage_max_ms", maxima)
    report["snapshots"].append(dict(nodes=count, pairs=checked, active=active, rss_mib=rss,
                                    slow_syncs=slow, max_ms=maxima, rechecks=read_only_attempt))


def add(target):
    then = time.monotonic()
    result = subprocess.run(
        [binary, "join", "--cluster", "./hourwing-data", "--node", str(target)],
        cwd=folder,
        capture_output=True,
        timeout=130,
    )
    assert result.returncode == 0, result.stderr
    return round(time.monotonic() - then, 3)


def churn(w):
    data = mixed.wire.write_payload(
        ({"__name__": "rotating_total", "id": str(w * changing + index)}, start + w * 5, w + 1)
        for index in range(changing)
    )
    code, body = probe.latency.post(port, mixed.API + "/write", data, timeout=30)
    assert code == 204, (code, body[:120])
    return time.monotonic()


def check_history():
    points = probe.verify_history(port, series, start, wave_index)
    path = (
        mixed.API
        + "/export?"
        + urlencode({"match[]": "rotating_total", "start": start, "end": start + 5 * wave_index})
    )
    code, payload = probe.latency.get(port, path, timeout=30)
    assert code == 200
    seen = set()
    for line in payload.splitlines():
        row = json.loads(line)
        ident = int(row["metric"]["id"])
        assert ident not in seen
        w = ident // changing
        assert row["timestamps"] == [(start + w * 5) * 1000] and row["values"] == [w + 1]
        seen.add(ident)
    assert seen == set(range(changing * wave_index))
    return dict(steady=points, rotating=len(seen), total=points + len(seen))


def wave(w, begin):
    answers = [
        queries.submit(
            mixed.read, port, series, start, w - 1, ("single", "instance", "range")[i % 3], begin + i / 2
        )
        for i in range(10)
    ]
    point = mixed.sample(w, start)
    pending = []
    rotated = writes.submit(churn, w)
    for i, prefix in enumerate(chunks):
        due = begin + i * 0.5
        mixed.pause(due)
        pending.append(writes.submit(mixed.write, port, prefix, point, due))
    received = [f.result() for f in pending]
    rotated_ms = (rotated.result() - begin) * 1000
    # Measure each ACK at receipt. Keep the coordinator deadline independently,
    # including any delay observing the futures or writing the progress log.
    latest_ms = max(rotated_ms, max(i * 500 + duration for i, duration in enumerate(received)))
    rotating_ms.append(round(rotated_ms, 3))
    ack_lags.append(round(max(0, latest_ms - 5000), 3))
    print("wave", w, "last ack", time.time(), "write ms peak", round(max(received), 2), flush=True)
    lag = max(0, time.monotonic() - begin - 5)
    lags.append(round(1000 * lag, 2))
    writems.extend(received)
    for answer in answers:
        name, elapsed, err = answer.result()
        assert not err, (name, err)
        readms.append(elapsed)
        if elapsed > 500:
            print("slow", name, elapsed, flush=True)
    mixed.pause(begin + 5)


parent = launch(True)
try:
    wait_for("start", lambda: "Hourwing ready" in log.read_text())
    original = children()
    start = int(time.time()) - 3600
    chunks = list(mixed.batches(series, start, series // 10))
    wave_index = 0
    for wave_index in [0, 1]:
        churn(wave_index)
        for chunk in chunks:
            mixed.write(port, chunk, mixed.sample(wave_index, start), time.monotonic())
    wave_index = 2
    lags = []
    ack_lags = []
    rotating_ms = []
    writems = []
    readms = []
    verify(3)
    with (
        concurrent.futures.ThreadPoolExecutor(12) as writes,
        concurrent.futures.ThreadPoolExecutor(8) as queries,
        concurrent.futures.ThreadPoolExecutor(1) as op,
    ):
        for count in (4, 5, 6):
            begin = time.monotonic()
            transition = op.submit(add, count)
            for cycle in range(26):
                wave(wave_index, begin + cycle * 5)
                wave_index += 1
                if transition.done():
                    break
            else:
                raise RuntimeError("join did not finish during the offered writes")
            print("join", count, "seconds", transition.result(), "waves", cycle + 1)
            report["joins"].append(dict(nodes=count, seconds=transition.result(), waves=cycle + 1))
            assert children()[:3] == original
            verify(count)
    print("timed writes", len(writems) + len(lags), "queries", len(readms), "wave lag", lags)

    def p99(samples):
        return round(sorted(samples)[(99 * len(samples) - 1) // 100], 2)

    print("fixed write p99 ms", p99(writems), "read p99 ms", p99(readms))
    report["live"] = check_history()
    print("before restart points", report["live"])
    parent.terminate()
    exit_code = parent.wait(26)
    assert exit_code == 0
    parent = launch(False)
    wait_for("restart", lambda: log.read_text().count("Hourwing ready") >= 2)
    verify(6)
    report["restarted"] = check_history()
    print("after restart points", report["restarted"])
    report.update(lag_ms=lags, ack_lag_ms=ack_lags, rotating_ms=rotating_ms,
                  write_ms=[round(value, 3) for value in writems],
                  read_ms=[round(value, 3) for value in readms],
                  write=mixed.percentiles(writems), read=mixed.percentiles(readms))
    if args.out:
        args.out.write_text(json.dumps(report, indent=2) + "\n")
finally:
    if parent.poll() is None:
        parent.terminate()
    try:
        parent.wait(26)
    finally:
        temporary.cleanup()
