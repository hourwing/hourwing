"""Small, strict fixture codec for Prometheus v3.16.0 sampled Remote Read.

Field numbers and types follow prompb/remote.proto and prompb/types.proto.
Doubles are represented by their exact IEEE 754 bit patterns in evidence.
"""
import struct


def varint(value):
    value &= (1 << 64) - 1
    out = bytearray()
    while value >= 128:
        out.append((value & 127) | 128)
        value >>= 7
    return bytes(out) + bytes([value])


def take_varint(data, pos):
    value = 0
    for shift in range(0, 70, 7):
        if pos >= len(data):
            break
        octet = data[pos]
        pos += 1
        if shift == 63 and octet > 1:
            break
        value |= (octet & 127) << shift
        if octet < 128:
            return value, pos
    raise ValueError("truncated or overflowing varint")


def fields(data):
    pos = 0
    while pos < len(data):
        key, pos = take_varint(data, pos)
        tag, kind = divmod(key, 8)
        if not tag or kind not in (0, 1, 2):
            raise ValueError(f"unexpected field key {key}")
        if kind == 0:
            value, pos = take_varint(data, pos)
        else:
            width = 8
            if kind == 2:
                width, pos = take_varint(data, pos)
            end = pos + width
            if end > len(data):
                raise ValueError("truncated field")
            value, pos = data[pos:end], end
        yield tag, kind, value


def uint(tag, value):
    return varint(tag << 3) + varint(value)


def message(tag, value):
    return varint(tag << 3 | 2) + varint(len(value)) + value


def double(tag, value):
    return varint(tag << 3 | 1) + struct.pack("<d", value)


def zigzag(value):
    return value * 2 if value >= 0 else -value * 2 - 1


def unzigzag(value):
    return (value >> 1) ^ -(value & 1)


def signed(value):
    return value if value < 1 << 63 else value - (1 << 64)


def bits(value):
    return "0x" + value[::-1].hex()


def snappy(raw):
    if not raw:
        return b"\x00"
    n = len(raw) - 1
    if n < 60:
        header = bytes([n << 2])
    else:
        width = (n.bit_length() + 7) // 8
        header = bytes([(59 + width) << 2]) + n.to_bytes(width, "little")
    return varint(len(raw)) + header + raw


def unsnappy(raw):
    size, pos = take_varint(raw, 0)
    if size > 1 << 20:
        raise ValueError("fixture exceeds 1 MiB of decoded Snappy data")
    out = bytearray()
    while pos < len(raw):
        tag = raw[pos]
        pos += 1
        kind = tag & 3
        if kind == 0:
            n = tag >> 2
            if n >= 60:
                width = n - 59
                if pos + width > len(raw):
                    raise ValueError("truncated Snappy literal length")
                n = int.from_bytes(raw[pos:pos + width], "little")
                pos += width
            n += 1
            if pos + n > len(raw) or len(out) + n > size:
                raise ValueError("invalid Snappy literal")
            out.extend(raw[pos:pos + n])
            pos += n
            continue
        width = (0, 1, 2, 4)[kind]
        n = ((tag >> 2) & 7) + 4 if kind == 1 else (tag >> 2) + 1
        if pos + width > len(raw):
            raise ValueError("truncated Snappy copy offset")
        offset = int.from_bytes(raw[pos:pos + width], "little")
        if kind == 1:
            offset |= (tag & 224) << 3
        pos += width
        if not 0 < offset <= len(out) or len(out) + n > size:
            raise ValueError("invalid Snappy copy")
        for _ in range(n):
            out.append(out[-offset])
    if len(out) != size:
        raise ValueError("Snappy decoded length mismatch")
    return bytes(out)


def histogram(ts, spec):
    fl = spec["kind"] == "float"
    number = double if fl else uint
    out = number(2 if fl else 1, spec["count"]) + double(3, spec["sum"])
    out += uint(4, zigzag(spec["schema"])) + double(5, spec["zero_threshold"])
    out += number(7 if fl else 6, spec["zero_count"])
    for side, spans, deltas, counts in (("negative", 8, 9, 10), ("positive", 11, 12, 13)):
        for offset, length in spec[side + "_spans"]:
            out += message(spans, uint(1, zigzag(offset)) + uint(2, length))
        if fl:
            out += message(counts, b"".join(struct.pack("<d", x) for x in spec[side]))
        else:
            out += message(deltas, b"".join(varint(zigzag(x)) for x in spec[side]))
    return out + uint(14, spec["reset_hint"]) + uint(15, ts)


def write_request(rows):
    out = b""
    for row in rows:
        series = b""
        for name, value in sorted(row["labels"].items()):
            series += message(1, message(1, name.encode()) + message(2, value.encode()))
        for ts, value in row.get("samples", []):
            series += message(2, double(1, value) + uint(2, ts))
        for ts, spec in row.get("histograms", []):
            series += message(4, histogram(ts, spec))
        out += message(1, series)
    return snappy(out)


def read_request(queries):
    out = b""
    for start, end, name in queries:
        # EQ (0) is the proto3 default. Include SAMPLES explicitly.
        matcher = message(2, b"__name__") + message(3, name.encode())
        out += message(1, uint(1, start) + uint(2, end) + message(3, matcher))
    return snappy(out + uint(2, 0))


# Rules carry the wire type, decoder, and default. A list default allows packed
# or unpacked repeated scalars, and permits repeated embedded messages.
def decode(data, rules):
    out = {name: [] if default == [] else default
           for name, _, _, default in rules.values()}
    used = set()
    for tag, kind, raw in fields(data):
        if tag not in rules:
            raise ValueError(f"unexpected field {tag}")
        name, native, parse, default = rules[tag]
        if default == []:
            if kind == native:
                out[name].append(parse(raw))
            elif kind == 2 and native in (0, 1):
                pos = 0
                while pos < len(raw):
                    if native == 0:
                        value, pos = take_varint(raw, pos)
                    else:
                        value, pos = raw[pos:pos + 8], pos + 8
                        if len(value) != 8:
                            raise ValueError(f"truncated fixed64 for {name}")
                    out[name].append(parse(value))
            else:
                raise ValueError(f"incorrect wire type for {name}")
        else:
            if kind != native or tag in used:
                raise ValueError(f"incorrect wire type or duplicate field for {name}")
            out[name] = parse(raw)
            used.add(tag)
    return out


ZERO = bits(bytes(8))


def identity(value):
    return value


def text(value):
    return value.decode("utf-8")


def read_histogram(data):
    result = decode(data, {
        1: ("count_int", 0, identity, None), 2: ("count_float", 1, bits, None),
        3: ("sum", 1, bits, ZERO), 4: ("schema", 0, unzigzag, 0),
        5: ("zero_threshold", 1, bits, ZERO),
        6: ("zero_count_int", 0, identity, None), 7: ("zero_count_float", 1, bits, None),
        8: ("negative_spans", 2, span, []), 9: ("negative_deltas", 0, unzigzag, []),
        10: ("negative_counts", 1, bits, []),
        11: ("positive_spans", 2, span, []), 12: ("positive_deltas", 0, unzigzag, []),
        13: ("positive_counts", 1, bits, []), 14: ("reset_hint", 0, identity, 0),
        15: ("timestamp_ms", 0, signed, 0), 16: ("custom_values", 1, bits, []),
    })
    for name in ("count", "zero_count"):
        if sum(result[f"{name}_{kind}"] is not None for kind in ("int", "float")) != 1:
            raise ValueError(f"expected exactly one {name} variant")
    return result


def span(data):
    return decode(data, {1: ("offset", 0, unzigzag, 0), 2: ("length", 0, identity, 0)})


def label(data):
    row = decode(data, {1: ("name", 2, text, ""), 2: ("value", 2, text, "")})
    return [row["name"], row["value"]]


def sample(data):
    return decode(data, {1: ("value", 1, bits, ZERO), 2: ("timestamp_ms", 0, signed, 0)})


def timeseries(data):
    row = decode(data, {1: ("labels", 2, label, []), 2: ("samples", 2, sample, []),
                        4: ("histograms", 2, read_histogram, [])})
    labels = [name for name, _ in row["labels"]]
    if not labels or labels != sorted(set(labels)):
        raise ValueError("unsorted or duplicate Remote Read labels")
    for key in ("samples", "histograms"):
        stamps = [point["timestamp_ms"] for point in row[key]]
        if stamps != sorted(set(stamps)):
            raise ValueError(f"unsorted or duplicate Remote Read {key}")
    return row


def read_result(data):
    series = decode(data, {1: ("series", 2, timeseries, [])})["series"]
    return sorted(series, key=lambda row: row["labels"])


def read_response(body):
    return decode(unsnappy(body), {1: ("results", 2, read_result, [])})["results"]
