"""Encode the probe samples as Prometheus remote write 1.0."""

import struct


def varint(value):
    out = bytearray()
    while value >= 128:
        out.append((value & 127) | 128)
        value >>= 7
    out.append(value)
    return bytes(out)


def field(number, data):
    return varint(number * 8 + 2) + varint(len(data)) + data


def snappy_literal(raw):
    if not raw:
        return b"\0"
    size = len(raw) - 1
    if size < 60:
        tag = bytes([size << 2])
    else:
        width = (size.bit_length() + 7) // 8
        tag = bytes([(59 + width) << 2]) + size.to_bytes(width, "little")
    return varint(len(raw)) + tag + raw


def write_payload(rows):
    raw = bytearray()
    for labels, seconds, value in rows:
        series = bytearray()
        for key, val in sorted(labels.items()):
            series += field(1, field(1, key.encode()) + field(2, val.encode()))
        series += field(2, b"\x09" + struct.pack("<d", value) + b"\x10" + varint(seconds * 1000))
        raw += field(1, series)
    return snappy_literal(raw)
