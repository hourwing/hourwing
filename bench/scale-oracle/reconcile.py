#!/usr/bin/env python3
"""Reconcile one pinned 288-sample trace with a dedicated loopback Hourwing."""
import argparse
import hashlib
import http.client
import json
import os
import re
import signal
import sys
from pathlib import Path
from urllib.parse import urlencode

from normalize_export import MAX_BYTES, normalize

ROOT = Path(__file__).resolve().parent
MANIFEST_SHA = "985c68fae61c8a9d7a41006558c2be0d52b123abfad5130db3dfb99c030d0ba0"
TRACE_SHA = {
    "stable": "240a3c934e858598ddd374b3d13d02ab12b74d852b8a9f5d1645f6b70e3a9312",
    "churn": "488f4c5589e70b00da8d01a33939ba8a2986a14e38f98981e349e04c430894fd",
}
SAMPLES, PER_TICK, TIMEOUT = 288, 8, 5
WRITE = "/api/v1/write"
EXPORT = "/api/v1/export?" + urlencode({
    "match[]": '{__name__=~".+"}', "start": "1795162160", "end": "1795162519.999",
})
WRITE_HEADERS = {
    "Content-Type": "application/x-protobuf", "Content-Encoding": "snappy",
    "X-Prometheus-Remote-Write-Version": "0.1.0",
}


class RunFailure(Exception):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code


def endpoint(value):
    match = re.fullmatch(r"http://(127\.0\.0\.1|\[::1\]):([1-9][0-9]{0,4})/?", value)
    if not match or int(match[2]) > 65535:
        raise ValueError("expected http://127.0.0.1:PORT or http://[::1]:PORT")
    return match[1].strip("[]"), int(match[2])


def digest(blob):
    return hashlib.sha256(blob).hexdigest()


def pinned_file(path, size_limit, expected):
    with path.open("rb") as f:
        data = f.read(size_limit + 1)
    if len(data) > size_limit or digest(data) != expected:
        raise ValueError("size or pinned SHA-256 mismatch: " + path.name)
    return data


def varint(value):
    buf = bytearray()
    while value >= 128:
        buf.append((value & 127) | 128)
        value >>= 7
    buf.append(value)
    return bytes(buf)


def field(tag, data):
    return bytes([tag]) + varint(len(data)) + data


def remote_write(rows):
    # Prometheus v1: one series/sample per distinct label set in this tick.
    raw = bytearray()
    for row in rows:
        labels = bytearray()
        for name, value in sorted(row["labels"].items()):
            labels.extend(field(10, field(10, name.encode()) + field(18, value.encode())))
        sample = b"\x09" + bytes.fromhex(row["value_bits"])[::-1] + b"\x10" + varint(row["timestamp_ms"])
        raw.extend(field(10, labels + field(18, sample)))
    # Raw Snappy block with one literal. No framed stream or native dependency.
    n = len(raw) - 1
    if n < 60:
        tag = bytes([n << 2])
    else:
        width = (n.bit_length() + 7) // 8
        tag = bytes([(59 + width) << 2]) + n.to_bytes(width, "little")
    return varint(len(raw)) + tag + raw


def make_plan(mode, root):
    frozen = root / "frozen"
    pinned_file(frozen / "manifest.json", 4096, MANIFEST_SHA)
    data = pinned_file(frozen / (mode + ".ndjson"), 192 * 1024, TRACE_SHA[mode])
    rows = [json.loads(line) for line in data.splitlines()]
    if len(rows) != SAMPLES:
        raise ValueError("expected exactly 288 input samples")
    plan, bodies = [], bytearray()
    for first in range(0, SAMPLES, PER_TICK):
        batch = rows[first:first + PER_TICK]
        stamp = rows[0]["timestamp_ms"] + first // PER_TICK * 10000
        if any(r["timestamp_ms"] != stamp for r in batch):
            raise ValueError("unexpected tick layout")
        body = remote_write(batch)
        plan.append({"batch": len(plan) + 1, "first_row": first, "samples": len(batch),
                     "offset_ms": stamp - rows[0]["timestamp_ms"], "byte_offset": len(bodies),
                     "bytes": len(body), "sha256": digest(body)})
        bodies.extend(body)
    return rows, plan, bytes(bodies)


def sync(file):
    file.flush()
    os.fsync(file.fileno())


def sync_dir(directory):
    fd = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def save(path, data):
    with path.open("xb") as f:
        f.write(data)
        sync(f)
    sync_dir(path.parent)


def line(obj):
    return (json.dumps(obj, separators=(",", ":"), allow_nan=False) + "\n").encode()


def deadline(signum, frame):
    raise TimeoutError("request exceeded its five-second deadline")


def request(address, method, path, body, limit):
    # HTTPConnection goes directly to the numeric host and does not follow redirects.
    conn = http.client.HTTPConnection(*address, timeout=TIMEOUT)
    old = signal.signal(signal.SIGALRM, deadline)
    try:
        signal.setitimer(signal.ITIMER_REAL, TIMEOUT)
        conn.request(method, path, body=body, headers=WRITE_HEADERS if method == "POST" else {})
        with conn.getresponse() as reply:
            if reply.getheader("X-VictoriaMetrics-Is-Partial-Response", "").lower() == "true":
                raise ValueError("endpoint reported a partial response")
            length = reply.getheader("Content-Length")
            if length is not None and (not re.fullmatch(r"[0-9]{1,12}", length) or int(length) > limit):
                raise ValueError("invalid or oversized response Content-Length")
            data = reply.read(limit + 1)
            if len(data) > limit or (length is not None and len(data) != int(length)):
                raise ValueError("response truncated or over the byte limit")
            return reply.status, data
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, old)
        conn.close()


def exchange(address, method, path, body, limit, failure_code):
    try:
        return request(address, method, path, body, limit)
    except (OSError, ValueError, http.client.HTTPException) as exc:
        raise RunFailure(failure_code, f"{method} {path}: {exc}") from exc


def event(batch, kind):
    record = {"event": kind, "batch": batch["batch"], "sha256": batch["sha256"],
              "samples": batch["samples"]}
    if kind == "acked":
        record["status"] = 204
    return record


def verify_acks(path, plan):
    expected = [event(batch, kind) for batch in plan for kind in ("prepared", "acked")]
    with path.open("rb") as f:
        actual = f.read(32769)
    # Exact canonical records bind each 204 to one tick's bytes, count and position.
    if (len(actual) > 32768 or actual != b"".join(map(line, expected))
            or sum(batch["samples"] for batch in plan) != SAMPLES):
        raise RunFailure(3, "ACK ledger does not cover the 36 distinct writes / 288 samples")


def sample_index(rows):
    found, duplicates = {}, 0
    for row in rows:
        key = (tuple(sorted(row["labels"].items())), row["timestamp_ms"])
        if key in found:
            duplicates += 1
        else:
            found[key] = row["value_bits"]
    return found, duplicates


def compare(expected, actual):
    wanted, repeated = sample_index(expected)
    if repeated:
        raise ValueError("duplicate identity in pinned input")
    got, duplicates = sample_index(actual)
    return {"missing": len(wanted.keys() - got.keys()), "extra": len(got.keys() - wanted.keys()),
            "wrong_bits": sum(wanted[k] != got[k] for k in wanted.keys() & got.keys()),
            "duplicates": duplicates}


def run(mode, url, out, root=ROOT):
    address = endpoint(url)
    expected, plan, wire = make_plan(mode, root)
    out.mkdir(mode=0o700)  # Fresh evidence directory per attempt.
    sync_dir(out.parent)
    save(out / "plan.json", line({"mode": mode, "endpoint": url, "input_sha256": TRACE_SHA[mode],
                                  "manifest_sha256": MANIFEST_SHA, "write": WRITE, "export": EXPORT,
                                  "request_timeout_s": TIMEOUT, "batches": plan}))
    save(out / "requests.snappy", wire)
    status, preflight = exchange(address, "GET", EXPORT, None, MAX_BYTES, 4)
    save(out / "preflight.json", line({"status": status, "bytes": len(preflight), "sha256": digest(preflight)}))
    if status != 200 or preflight != b"":
        raise RunFailure(4, f"expected an empty export before writing, got HTTP {status}, {len(preflight)} bytes")
    ledger_path = out / "ack.ndjson"
    with ledger_path.open("xb") as ledger:
        sync_dir(out)
        for batch in plan:
            offset = batch["byte_offset"]
            body = wire[offset:offset + batch["bytes"]]
            ledger.write(line(event(batch, "prepared")))
            sync(ledger)
            status, reply = exchange(address, "POST", WRITE, body, 4096, 3)
            if status != 204 or reply:
                ledger.write(line({**event(batch, "unconfirmed"), "status": status, "reply_bytes": len(reply)}))
                sync(ledger)
                raise RunFailure(3, f"batch {batch['batch']}: expected empty HTTP 204, got {status}, {len(reply)} bytes")
            ledger.write(line(event(batch, "acked")))
            sync(ledger)
    verify_acks(ledger_path, plan)
    status, raw = exchange(address, "GET", EXPORT, None, MAX_BYTES, 4)
    save(out / "export.body", raw)
    save(out / "export.json", line({"path": EXPORT, "status": status, "bytes": len(raw), "sha256": digest(raw)}))
    if status != 200:
        raise RunFailure(4, f"export returned HTTP {status}")
    try:
        actual = normalize(raw)
    except ValueError as exc:
        raise RunFailure(4, f"invalid raw export: {exc}") from exc
    save(out / "observed.ndjson", b"".join(map(line, actual)))
    diff = compare(expected, actual)
    report = {"mode": mode, "acked_batches": len(plan), "acked_samples": SAMPLES,
              "observed_samples": len(actual), **diff}
    save(out / "result.json", line(report))
    print(json.dumps(report))
    if any(diff.values()):
        raise RunFailure(1, "raw samples differ from pinned input")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=TRACE_SHA, required=True)
    parser.add_argument("--endpoint", required=True)
    parser.add_argument("--out", type=Path, required=True, help="new evidence directory under an existing parent")
    args = parser.parse_args()
    try:
        run(args.mode, args.endpoint, args.out)
    except (OSError, ValueError, RunFailure) as exc:
        print(str(exc), file=sys.stderr)
        return exc.code if isinstance(exc, RunFailure) else 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
