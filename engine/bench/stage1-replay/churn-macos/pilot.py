#!/usr/bin/env python3
"""Deterministic Remote Write churn pilot for an owned loopback store."""
import ctypes
from contextlib import contextmanager
from datetime import datetime, timezone
from functools import cache
import gzip
import hashlib
import http.client
import json
import os
from pathlib import Path
import platform
import math
import statistics
import shutil
import socket
import struct
import subprocess
import time
import urllib.parse

import linux_stats

SLOTS = 12_000
POINTS_PER_SECOND = 1_000
WARMUP = SLOTS // POINTS_PER_SECOND
SECONDS = 120
SEED = 66_000_425
LOGICAL_START_MS = 1_795_488_000_000
METRIC = "hourwing_churn_pilot"
MASK = (1 << 64) - 1
CANDIDATE = "66eafd72d42401c375d70c5154710c8bf8b3efb8"
MAC_VM = "d5bb8869bfe53a3832e7f826a2090ce6c1832afc59d1ab1b66b2d22b13d9dfc6"


def require(ok, why):
    if not ok:
        raise RuntimeError(why)


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def sha(data):
    return hashlib.sha256(data).hexdigest()


def write(path, data):
    path.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n")


def mix(x):
    z = (x + 0x9E3779B97F4A7C15) & MASK
    z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & MASK
    z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & MASK
    return z ^ (z >> 31)


def labels(slot, generation):
    return dict(sorted({"__name__": METRIC, "cycle_id": f"{generation:06d}",
                        "instance": f"local-{slot // 1000:02d}", "job": "hourwing-isolated-pilot",
                        "series_id": f"{slot:05d}",
                        **{f"label_key_{level}": f"value_{mix(SEED ^ slot ^ (level << 32)) % 32:02d}"
                           for level in range(10)}}.items()))


def varint(number):
    data = bytearray()
    while number >= 128:
        data.append((number & 127) | 128)
        number >>= 7
    data.append(number)
    return bytes(data)


def blob(field, data):
    return varint(field << 3 | 2) + varint(len(data)) + data


def snappy_literal(data):
    """Raw Snappy with a literal tag. Equal-width labels keep wire bytes strictly matched."""
    size = len(data) - 1
    if size < 60:
        tag = bytes([size << 2])
    else:
        nbytes = (size.bit_length() + 7) // 8
        tag = bytes([(59 + nbytes) << 2]) + size.to_bytes(nbytes, "little")
    return varint(len(data)) + tag + data


def fixture(churn, *, seconds=SECONDS):
    expected = {}
    frames = []
    stable_identities = [tuple(labels(slot, 0).items()) for slot in range(SLOTS)]
    for tick in range(WARMUP + seconds):
        timestamp = LOGICAL_START_MS + 1000 * tick
        generation = tick // WARMUP if churn else 0
        first = tick % WARMUP * POINTS_PER_SECOND
        series = []
        cycle = str(generation).zfill(6)
        for slot in range(first, first + POINTS_PER_SECOND):
            base = stable_identities[slot]
            identity = base[:1] + (("cycle_id", cycle),) + base[2:] if generation else base
            value = float((mix(SEED ^ (tick << 32) ^ slot) % 20_001) - 10_000)
            bits = struct.pack("<d", value)
            expected[(identity, timestamp)] = bits
            encoded = b"".join(blob(1, blob(1, key.encode()) + blob(2, text.encode())) for key, text in identity)
            sample = b"\x09" + bits + b"\x10" + varint(timestamp)
            series.append(blob(1, encoded + blob(2, sample)))
        frames.append(snappy_literal(b"".join(series)))
    return frames, expected


def digest_points(points):
    digest = hashlib.sha256()
    for (identity, timestamp), bits in sorted(points.items()):
        digest.update(json.dumps([identity, timestamp, bits.hex()], separators=(",", ":")).encode() + b"\n")
    return digest.hexdigest()


def fetch(connection, path, method="GET", body=None, headers=None):
    connection.request(method, path, body, headers or {})
    response = connection.getresponse()
    return response.status, response.read()


@contextmanager
def server(binary, engine, directory, log):
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    opts = (["--listen", f"127.0.0.1:{port}", "--data-dir", str(directory)] if engine == "hourwing" else
            [f"-httpListenAddr=127.0.0.1:{port}", f"-storageDataPath={directory}", "-retentionPeriod=100y"])
    with log.open("xb") as stream:
        proc = subprocess.Popen([str(binary), *opts], stdin=subprocess.DEVNULL, stdout=stream, stderr=stream,
                                env={"PATH": "/usr/bin:/bin:/usr/sbin:/sbin", "LC_ALL": "C"})
        try:
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline and proc.poll() is None:
                connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
                try:
                    code, _ = fetch(connection, "/health")
                    if code == 200:
                        break
                except OSError:
                    pass
                finally:
                    connection.close()
                time.sleep(0.04)
            else:
                raise RuntimeError(f"server not ready: {log}")
            yield port, proc
        finally:
            if proc.poll() is None:
                proc.terminate()
            try:
                code = proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                raise
            require(code == 0, f"server exit code {code}: {log}")


class RusagePrefix(ctypes.Structure):
    _fields_ = [
        ("uuid", ctypes.c_uint8 * 16), ("user_time", ctypes.c_uint64),
        ("system_time", ctypes.c_uint64), ("package_idle_wakeups", ctypes.c_uint64),
        ("interrupt_wakeups", ctypes.c_uint64), ("pageins", ctypes.c_uint64),
        ("wired_size", ctypes.c_uint64), ("resident_size", ctypes.c_uint64),
        ("remaining_v4_fields", ctypes.c_uint64 * 128),
    ]


@cache
def libproc():
    lib = ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True)
    lib.proc_pid_rusage.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_void_p]
    lib.proc_pid_rusage.restype = ctypes.c_int
    return lib


class MachTimebase(ctypes.Structure):
    _fields_ = [("numer", ctypes.c_uint32), ("denom", ctypes.c_uint32)]


def mach_timebase():
    info = MachTimebase()
    get_timebase = ctypes.CDLL(None).mach_timebase_info
    get_timebase.argtypes = [ctypes.POINTER(MachTimebase)]
    get_timebase.restype = ctypes.c_int
    require(get_timebase(ctypes.byref(info)) == 0 and info.numer > 0 and info.denom > 0,
            "cannot read Darwin Mach timebase")
    return {"numer": info.numer, "denom": info.denom}


def cpu_seconds(start, end, timebase):
    require(all(end[key] >= start[key] for key in ("user", "system")), "Darwin CPU counters went backwards")
    elapsed_ticks = (end["user"] - start["user"]) + (end["system"] - start["system"])
    return elapsed_ticks * timebase["numer"] / (timebase["denom"] * 10**9)


def process_metrics(pid):
    counters = RusagePrefix()
    status = libproc().proc_pid_rusage(pid, 4, ctypes.byref(counters))
    require(status == 0 and counters.resident_size > 0,
            f"cannot sample owned Darwin child {pid}: errno={ctypes.get_errno()}")
    return {"rss_bytes": counters.resident_size,
            "cpu_ticks": {"user": counters.user_time, "system": counters.system_time}}


def readback(port, output, expected, *, seconds=SECONDS):
    params = urllib.parse.urlencode({"match[]": "{__name__=\"" + METRIC + "\"}",
                                     "start": LOGICAL_START_MS // 1000,
                                     "end": LOGICAL_START_MS // 1000 + WARMUP + seconds - 1})
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=25)
    started = time.monotonic()
    try:
        status, content = fetch(connection, "/api/v1/export?" + params)
    finally:
        connection.close()
    timing = time.monotonic() - started
    with output.open("xb") as f, gzip.GzipFile(filename="", fileobj=f, mode="wb", mtime=0) as compressed:
        compressed.write(content)
    require(status == 200, f"export returned HTTP {status}")
    observed = {}
    duplicates = 0
    for line in content.splitlines():
        record = json.loads(line)
        identity = tuple(sorted(record["metric"].items()))
        for timestamp, value in zip(record["timestamps"], record["values"], strict=True):
            key = identity, timestamp
            duplicates += key in observed
            observed[key] = struct.pack("<d", value)
    missing = expected.keys() - observed.keys()
    extra = observed.keys() - expected.keys()
    changed = sum(expected[key] != observed[key] for key in expected.keys() & observed.keys())
    return {"status": status, "seconds": timing, "body_sha256": sha(content),
            "expected_points": len(expected), "returned_points": len(observed) + duplicates,
            "distinct_series": len({key[0] for key in observed}), "missing": len(missing), "extra": len(extra),
            "duplicate": duplicates, "wrong_value_bits": changed, "digest": digest_points(observed),
            "ok": not (missing or extra or changed or duplicates)}


def allocated(path):
    return int(subprocess.check_output(["du", "-sk", str(path)], text=True).split()[0]) * 1024


def run(engine, binary, folder, churn, frames, expected, *, seconds=SECONDS):
    folder.mkdir()
    linux = platform.system() == "Linux"
    if linux:
        timebase = linux_stats.timebase()
        sample = lambda pid: linux_stats.process_metrics(pid, timebase)
        elapsed_cpu = linux_stats.cpu_seconds
        proof = {"linux_timebase": timebase, "execution": "Linux loopback, sequential, fresh stores"}
    else:
        timebase = mach_timebase()
        sample = process_metrics
        elapsed_cpu = cpu_seconds
        proof = {"mach_timebase": timebase, "execution": "Mac loopback, sequential; three local paired rounds; no new spend"}
    metadata = {"candidate": CANDIDATE if engine == "hourwing" else "VictoriaMetrics v1.155.0",
                "binary_sha256": sha(binary.read_bytes()), "harness_sha256": sha(Path(__file__).read_bytes()),
                "engine": engine, "mode": "churn" if churn else "stable", "host": platform.platform(),
                "seed": SEED, "active_slots": SLOTS, "warmup_s": WARMUP, "planned_measurement_s": seconds,
                "logical_start_ms": LOGICAL_START_MS, "logical_reporting_points_per_s": POINTS_PER_SECOND,
                "logical_replacements_per_s_during_measurement": POINTS_PER_SECOND if churn else 0,
                "planned_total_points": len(expected), "wire_bytes": sum(len(frame) for frame in frames),
                "wire_sha256": sha(b"".join(frames)), "expected_digest": digest_points(expected),
                "expected_series": len({key[0] for key in expected}), "create_started_at_utc": now(), **proof}
    write(folder / "plan.json", metadata)
    (folder / "input-sha256.tsv").write_text("tick\tbytes\tsha256\n" + "".join(
        f"{i}\t{len(body)}\t{sha(body)}\n" for i, body in enumerate(frames)))
    print(f"{now()} start {engine}/{metadata['mode']} slots={SLOTS} points/s={POINTS_PER_SECOND}", flush=True)
    header = {"Content-Type": "application/x-protobuf", "Content-Encoding": "snappy",
              "X-Prometheus-Remote-Write-Version": "0.1.0"}
    ticks = []
    store = folder / "store"
    with server(binary, engine, store, folder / "server.log") as (port, proc):
        write(folder / "listener.json", {"address": "127.0.0.1", "port": port, "pid": proc.pid, "at_utc": now()})
        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        try:
            with (folder / "writes.ndjson").open("x", buffering=1) as trace:
                start = time.monotonic() + 0.05
                measurement_start = start + WARMUP
                end = measurement_start + seconds
                for tick, frame in enumerate(frames):
                    due = start + tick
                    time.sleep(max(0.0, due - time.monotonic()))
                    sent = time.monotonic()
                    if tick == WARMUP:
                        print(f"{now()} measure {engine}/{metadata['mode']} {seconds}s", flush=True)
                        metadata["measurement_started_at_utc"] = now()
                        cpu_start = time.process_time()
                        cpu_start_sample = sample(proc.pid)
                    status, error = fetch(connection, "/api/v1/write", "POST", frame, header)
                    ack = time.monotonic()
                    row = {"tick": tick, "phase": "warmup" if tick < WARMUP else "measure",
                           "scheduled_ns": round(due * 1e9), "send_ns": round(sent * 1e9),
                           "ack_ns": round(ack * 1e9), "status": status,
                           "sent_points": POINTS_PER_SECOND, "acked_points": POINTS_PER_SECOND if status == 204 else 0,
                           "send_lag_ms": (sent - due) * 1000, "ack_ms": (ack - sent) * 1000,
                           "logical_replacements": POINTS_PER_SECOND if churn and tick >= WARMUP else 0,
                           "db": sample(proc.pid)}
                    if error:
                        row["body"] = error.decode(errors="replace")[:500]
                    ticks.append(row)
                    trace.write(json.dumps(row) + "\n")
                time.sleep(max(0.0, end - time.monotonic()))
                actual_end = time.monotonic()
                metadata["measurement_finished_at_utc"] = now()
                metadata["actual_measured_window_s"] = actual_end - measurement_start
                metadata["client_cpu_s_over_measured_window"] = time.process_time() - cpu_start
                cpu_end_sample = sample(proc.pid)
                if linux:
                    pid_start = cpu_start_sample["process_start_ticks"]
                    require(cpu_end_sample["process_start_ticks"] == pid_start, "Linux process changed")
                    metadata["server_process_start_ticks"] = pid_start
                cpu_ticks_start, cpu_ticks_end = (r["cpu_ticks"] for r in (cpu_start_sample, cpu_end_sample))
                metadata["server_cpu_ticks"] = {"start": cpu_ticks_start, "end": cpu_ticks_end}
                metadata["server_cpu_s_over_measured_window"] = elapsed_cpu(cpu_ticks_start, cpu_ticks_end, timebase)
        finally:
            connection.close()
        metadata["live_store_bytes_before_reads"] = allocated(store)
        live = readback(port, folder / "live.ndjson.gz", expected, seconds=seconds)
    metadata["stopped_store_bytes"] = allocated(store)
    with server(binary, engine, store, folder / "reopen.log") as (port, proc):
        write(folder / "reopen-listener.json", {"address": "127.0.0.1", "port": port, "pid": proc.pid, "at_utc": now()})
        metadata["reopened_store_bytes_before_read"] = allocated(store)
        cold = readback(port, folder / "reopen.ndjson.gz", expected, seconds=seconds)
    measured = [row for row in ticks if row["phase"] == "measure"]
    times = sorted(row["ack_ms"] for row in measured)
    resources = [row["db"]["rss_bytes"] for row in measured if row["db"]]
    metadata.update(
        total_input_points=sum(row["sent_points"] for row in ticks), total_acked_points=sum(row["acked_points"] for row in ticks),
        measured_input_points=sum(row["sent_points"] for row in measured),
        measured_acked_points=sum(row["acked_points"] for row in measured),
        measured_replacements=sum(row["logical_replacements"] for row in measured),
        measured_rss_max_bytes=max(resources, default=None), ack_ms_p50=statistics.median(times),
        ack_ms_p99=times[math.ceil(0.99 * len(times)) - 1], ack_ms_max=times[-1],
        max_send_lag_ms=max(row["send_lag_ms"] for row in measured),
        max_ack_after_tick_ms=max((row["ack_ns"] - row["scheduled_ns"]) / 1e6 for row in measured),
        live_readback=live, reopened_readback=cold, ended_at_utc=now())
    metadata["ok"] = (metadata["total_input_points"] == metadata["total_acked_points"] == len(expected)
                      and metadata["max_send_lag_ms"] <= 125 and metadata["max_ack_after_tick_ms"] < 1000
                      and abs(metadata["actual_measured_window_s"] - seconds) <= 0.15
                      and live["ok"] and cold["ok"] and live["digest"] == cold["digest"] == metadata["expected_digest"])
    write(folder / "result.json", metadata)
    print(f"{now()} end {engine}/{metadata['mode']} ok={metadata['ok']} ack={metadata['total_acked_points']}", flush=True)
    return metadata
