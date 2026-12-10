#!/usr/bin/env python3
"""Bounded fixture-only normalizer for Hourwing's selected raw export NDJSON."""
import argparse
import json
import math
import struct
import sys
from pathlib import Path

SOURCE = "96fa8af0ec986eaabfaef7640fcc5a2c46ef7ef7"
MAX_BYTES = 2 * 1024 * 1024
MAX_SAMPLES = 2048
MAX_LABELS = 64
MAX_JS_INTEGER = (1 << 53) - 1


class IntegerToken(str):
    """Keep -0 and integer timestamp syntax distinct from strings and floats."""


def unique_object(items):
    obj = {}
    for name, value in items:
        if name in obj:
            raise ValueError("duplicate JSON key: " + repr(name))
        obj[name] = value
    return obj


def bad_constant(token):
    raise ValueError("nonstandard numeric constant " + token)


def valid_text(text):
    if type(text) is not str or not text or "\ufffd" in text:
        return False
    text.encode("utf-8", errors="strict")
    return True


def value_bits(value):
    if type(value) is IntegerToken and len(value) <= 512:
        number = float(value)
    elif type(value) is float:
        number = value
    else:
        raise ValueError("expected a finite JSON numeric value (not null, string or boolean)")
    if not math.isfinite(number):
        raise ValueError("numeric value is non-finite")
    return struct.pack(">d", number).hex()


def timestamp_ms(token):
    if type(token) is not IntegerToken or len(token) > 17 or token == "-0":
        raise ValueError("expected an integer epoch millisecond timestamp")
    stamp = int(token)
    if abs(stamp) > MAX_JS_INTEGER:
        raise ValueError("timestamp exceeds the oracle's exact JS integer range")
    return stamp


def normalize(body):
    if len(body) > MAX_BYTES:
        raise ValueError("body exceeds fixture size limit")
    # Split on LF, not splitlines(): U+2028 and U+2029 are valid inside JSON strings.
    lines = body.decode("utf-8", errors="strict").split("\n")
    if lines[-1] == "":
        lines.pop()
    samples = []
    for index, line in enumerate(lines, 1):
        try:
            if not line.strip():
                raise ValueError("blank export row")
            row = json.loads(
                line, object_pairs_hook=unique_object, parse_int=IntegerToken,
                parse_constant=bad_constant,
            )
            if not isinstance(row, dict) or set(row) != {"metric", "timestamps", "values"}:
                raise ValueError("expected raw export metric/timestamps/values row")
            metric, times, values = row["metric"], row["timestamps"], row["values"]
            if (not isinstance(metric, dict) or not 0 < len(metric) <= MAX_LABELS
                    or "__name__" not in metric
                    or not all(valid_text(k) and valid_text(v) for k, v in metric.items())):
                raise ValueError("invalid, empty or potentially lossy labels")
            if (not isinstance(times, list) or not isinstance(values, list)
                    or not times or len(times) != len(values)):
                raise ValueError("nonempty parallel timestamps and values arrays required")
            if len(samples) + len(times) > MAX_SAMPLES:
                raise ValueError("observation exceeds fixture sample limit")
            labels = dict(sorted(metric.items()))
            prev = None
            for t, v in zip(times, values):
                stamp = timestamp_ms(t)
                if prev is not None and stamp <= prev:
                    raise ValueError("timestamps are not strictly increasing in this export row")
                prev = stamp
                samples.append({"timestamp_ms": stamp, "labels": labels,
                                "value_bits": value_bits(v)})
        except (UnicodeError, ValueError, OverflowError, RecursionError) as e:
            raise ValueError("line {}: {}".format(index, e)) from e
    return samples


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("capture", type=Path, help="saved successful /api/v1/export HTTP body")
    args = ap.parse_args()
    try:
        with args.capture.open("rb") as f:
            body = f.read(MAX_BYTES + 1)
        samples = normalize(body)
    except (OSError, ValueError) as e:
        print("invalid export: {}".format(e), file=sys.stderr)
        return 2
    for sample in samples:
        print(json.dumps(sample, ensure_ascii=True, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    sys.exit(main())
