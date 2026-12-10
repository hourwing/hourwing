"""Deterministic paced input and bounded exact export verification."""

from dataclasses import dataclass
import gzip
import hashlib
import http.client
import json
import struct
import time
from urllib.parse import urlencode

import pilot


@dataclass(frozen=True)
class Shape:
    slots: int = 100_000
    period: int = 15
    measured: int = 60
    churn: int = 1_000
    shard_slots: int = 10_000

    def __post_init__(self):
        pilot.require(0 < self.period <= 15 and 0 < self.churn <= self.slots // self.period
                      and 0 < self.slots <= 100_000 and 0 < self.measured <= 60
                      and self.measured % self.period == 0 and 0 < self.shard_slots <= 10_000
                      and self.shard_slots % 1000 == 0,
                      "invalid bounded pilot geometry")

    @property
    def seconds(self):
        return self.period + self.measured

    @property
    def points(self):
        return self.slots * (self.seconds // self.period)

    def interval(self, tick):
        phase = tick % self.period
        return self.slots * phase // self.period, self.slots * (phase + 1) // self.period

    def generation(self, slot, tick, churn):
        if not churn:
            return 0
        low, high = self.interval(tick)
        width = high - low
        for cycle in range(tick // self.period, 0, -1):
            if (slot - low - (cycle - 1) * self.churn) % width < self.churn:
                return cycle
        return 0


FULL = Shape()
HEADER = {"Content-Type": "application/x-protobuf", "Content-Encoding": "snappy",
          "X-Prometheus-Remote-Write-Version": "0.1.0"}
MAX_SHARD_BYTES = 16 * 1024**2
MAX_LINE = 64 * 1024


def ts(tick):
    return pilot.LOGICAL_START_MS + tick * 1000


def bits(slot, tick):
    return struct.pack("<d", float(pilot.mix(pilot.SEED ^ (tick << 32) ^ slot) % 20_001 - 10_000))


def frame(shape, tick, churn, logical):
    low, high = shape.interval(tick)
    now, series = pilot.varint(ts(tick)), bytearray()
    for slot in range(low, high):
        raw = bits(slot, tick)
        generation = shape.generation(slot, tick, churn)
        logical.update(struct.pack("<IQ", slot, ts(tick)) + raw)
        labels = pilot.labels(slot, generation)
        encoded = b"".join(pilot.blob(1, pilot.blob(1, key.encode()) + pilot.blob(2, value.encode()))
                           for key, value in labels.items())
        series.extend(pilot.blob(1, encoded + pilot.blob(2, b"\x09" + raw + b"\x10" + now)))
    return pilot.snappy_literal(series)


def input_plan(shape=FULL, root=None):
    if root is not None:
        root.mkdir()
    modes = {}
    for mode in ("stable", "churn"):
        path = None if root is None else root / mode
        if path is not None:
            path.mkdir()
        wire, logical = hashlib.sha256(), hashlib.sha256()
        frames = []
        for tick in range(shape.seconds):
            body = frame(shape, tick, mode == "churn", logical)
            wire.update(body)
            low, high = shape.interval(tick)
            frames.append({"tick": tick, "points": high - low, "bytes": len(body), "sha256": pilot.sha(body),
                           "replaced": shape.churn if mode == "churn" and tick >= shape.period else 0})
            if path is not None:
                (path / f"{tick:03d}.snappy").write_bytes(body)
        modes[mode] = {"wire_sha256": wire.hexdigest(), "logical_sha256": logical.hexdigest(), "frames": frames,
                       "wire_bytes": sum(row["bytes"] for row in frames)}
    stable, churn = (modes[k] for k in ("stable", "churn"))
    pilot.require(stable["logical_sha256"] == churn["logical_sha256"] and
                  [x["bytes"] for x in stable["frames"]] == [x["bytes"] for x in churn["frames"]],
                  "paired logical inputs or frame widths differ")
    return modes


def pins(modes):
    return {key: {field: mode[field] for field in ("wire_sha256", "wire_bytes", "logical_sha256")}
            for key, mode in modes.items()}


def verified_frame(path, pin):
    with path.open("rb") as stream:
        body = stream.read(pin["bytes"] + 1)
    pilot.require(len(body) == pin["bytes"] and pilot.sha(body) == pin["sha256"], "spooled input frame differs")
    return body


def post(connection, body):
    connection.request("POST", "/api/v1/write", body, HEADER)
    reply = connection.getresponse()
    return reply.status, reply.read(1024)


def shards(shape):
    for low in range(0, shape.slots, shape.shard_slots):
        high = min(shape.slots, low + shape.shard_slots)
        names = [f"local-{slot // 1000:02d}" for slot in range(low, high, 1000)]
        matcher = "=" if len(names) == 1 else "=~"
        selector = '{__name__="' + pilot.METRIC + '",instance' + matcher + '"' + "|".join(names) + '"}'
        yield low, high, selector


def capture(port, directory, shape, *, phase_seconds=40):
    directory.mkdir()
    clock_end = time.monotonic() + phase_seconds
    rows = []
    for index, (low, high, selector) in enumerate(shards(shape)):
        remaining = clock_end - time.monotonic()
        pilot.require(remaining > 0, "segmented export phase exceeded its deadline")
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=min(remaining, 10))
        query = urlencode({"match[]": selector, "start": ts(0) // 1000, "end": ts(shape.seconds - 1) // 1000})
        digest, size = hashlib.sha256(), 0
        path = directory / f"{index:02d}.ndjson.gz"
        began = time.monotonic_ns()
        try:
            conn.request("GET", "/api/v1/export?" + query)
            response = conn.getresponse()
            if response.status != 200:
                raise RuntimeError(f"export HTTP {response.status}: {response.read(1024)!r}")
            with path.open("xb") as dest, gzip.GzipFile(filename="", mode="wb", fileobj=dest, mtime=0, compresslevel=1) as dst:
                while chunk := response.read(64 * 1024):
                    size += len(chunk)
                    pilot.require(size <= MAX_SHARD_BYTES and time.monotonic() < clock_end,
                                  "segmented export exceeded its byte or time budget")
                    digest.update(chunk)
                    dst.write(chunk)
        finally:
            conn.close()
        ended = time.monotonic_ns()
        pilot.require(ended <= round(clock_end * 1e9), "export phase exceeded its deadline")
        rows.append({"shard": index, "low": low, "high": high, "selector": selector, "status": 200, "file": path.name,
                     "start_ns": began, "end_ns": ended, "body_sha256": digest.hexdigest(), "body_bytes": size})
    pilot.write(directory / "index.json", rows)
    return rows


def audit_exports(directory, rows, shape, churn):
    cycles = shape.seconds // shape.period
    totals = {name: 0 for name in ("expected", "observed", "missing", "extra", "duplicate", "wrong_bits", "identities")}
    details = []
    for index, ((low, high, selector), row) in enumerate(zip(shards(shape), rows, strict=True)):
        name = f"{index:02d}.ndjson.gz"
        pilot.require((row["shard"], row["low"], row["high"], row["selector"], row["status"], row["file"])
                      == (index, low, high, selector, 200, name) and row["start_ns"] <= row["end_ns"]
                      and (index == 0 or rows[index-1]["end_ns"] <= row["start_ns"]), "export shard coverage or clock differs")
        seen = [0] * (high - low)
        series = set()
        unknown, duplicate, wrong, count = 0, 0, 0, 0
        digest, size = hashlib.sha256(), 0
        with gzip.open(directory / name, "rb") as source:
            while line := source.readline(MAX_LINE + 1):
                size += len(line)
                pilot.require(len(line) <= MAX_LINE and size <= MAX_SHARD_BYTES, "NDJSON export too large")
                digest.update(line)
                record = json.loads(line)
                labels = record["metric"]
                slot, generation = int(labels["series_id"]), int(labels["cycle_id"])
                valid_series = (low <= slot < high and 0 <= generation < cycles and labels == pilot.labels(slot, generation))
                points = list(zip(record["timestamps"], record["values"], strict=True))
                if valid_series and points:
                    series.add((slot, generation))
                for when, value in points:
                    count += 1
                    tick, rem = divmod(when - ts(0), 1000) if type(when) is int else (-1, 1)
                    left, right = shape.interval(tick)
                    if (not valid_series or rem or not 0 <= tick < shape.seconds or not left <= slot < right
                            or shape.generation(slot, tick, churn) != generation):
                        unknown += 1
                        continue
                    flag = 1 << (tick // shape.period)
                    duplicate += bool(seen[slot - low] & flag)
                    seen[slot - low] |= flag
                    wrong += type(value) not in (int, float) or struct.pack("<d", value) != bits(slot, tick)
        pilot.require(size == row["body_bytes"] and digest.hexdigest() == row["body_sha256"], "export body fingerprint differs")
        expected = (high - low) * cycles
        detail = {"expected": expected, "observed": count, "missing": expected - sum(x.bit_count() for x in seen),
                  "extra": unknown, "duplicate": duplicate, "wrong_bits": wrong, "identities": len(series)}
        for key, value in detail.items():
            totals[key] += value
        details.append({"shard": index, **detail})
    pilot.require(totals["expected"] == shape.points, "export did not cover every expected slot")
    return {**totals, "shards": details}
