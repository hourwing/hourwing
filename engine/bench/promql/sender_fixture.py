"""Prometheus scrape fixture and decoder for the official sender's small requests."""
import struct

import native_histogram_wire as wire


EXP = "sender_exponential"
FLOAT = "sender_exponential_float"
MIXED = "sender_mixed"
GAUGE = "sender_temperature"
CLASSIC = "sender_classic"
CLASSIC_SUFFIXES = ("_bucket", "_count", "_sum")
CUSTOM_BOUNDS = (-2.0, 0.0, 0.3, 1.25, 4.5)
CUSTOM_COUNTS = (1, 2, 0, 3, 4, 1)  # Includes underflow, an empty bucket, and +Inf.
CUSTOM_SUM = 15.25
EXP_SUM = 24.75
STAGES = 4
STEP_MS = 1000
PROTOS = {"rw1": "prometheus.WriteRequest", "rw2": "io.prometheus.write.v2.Request"}
VERSIONS = {"rw1": "0.1.0", "rw2": "2.0.0"}
EXPOSITION = "application/vnd.google.protobuf; proto=io.prometheus.client.MetricFamily; encoding=delimited"


def names(mode):
    histograms = (EXP, FLOAT, MIXED, GAUGE)
    if mode == "rw2":
        return (*histograms, CLASSIC)
    return (*histograms, *(CLASSIC + suffix for suffix in CLASSIC_SUFFIXES))


def bits(value):
    return wire.bits(struct.pack("<d", value))


def family(name, metric_type, metric):
    """Encode a length-delimited scrape MetricFamily, not a remote-write message."""
    body = (wire.message(1, name.encode()) + wire.message(2, name.encode())
            + wire.uint(3, metric_type) + wire.message(4, metric))
    return wire.varint(len(body)) + body


def gauge(name, ts, value):
    return family(name, 1, wire.message(2, wire.double(1, value)) + wire.uint(6, ts))


def span(offset, length):
    return wire.uint(1, wire.zigzag(offset)) + wire.uint(2, length)


def exponential(name, ts, multiplier, float_native=False):
    # Schema 0. Observations: -1.5, two zeros, three 0.75s and four 6s.
    # The two positive spans cover (0.5, 1] and (4, 8].
    n = multiplier
    hist = (wire.double(2, EXP_SUM * n) + wire.uint(5, 0) + wire.double(6, 0.125)
            + wire.message(9, span(1, 1)) + wire.message(12, span(0, 1))
            + wire.message(12, span(2, 1)))
    if float_native:
        hist += (wire.double(4, 10 * n) + wire.double(8, 2 * n)
                 + wire.double(11, n) + wire.double(14, 3 * n) + wire.double(14, 4 * n))
    else:
        hist += (wire.uint(1, 10 * n) + wire.uint(7, 2 * n)
                 + wire.uint(10, wire.zigzag(n)) + wire.uint(13, wire.zigzag(3 * n))
                 + wire.uint(13, wire.zigzag(n)))
    return family(name, 4, wire.message(7, hist) + wire.uint(6, ts))


def exposition(path, ts, stage):
    n = stage + 1
    if path == "/native":
        mixed = gauge(MIXED, ts, -2.5 + stage) if stage < 2 else exponential(MIXED, ts, n)
        return (gauge(GAUGE, ts, 12.5 + stage) + exponential(EXP, ts, n)
                + exponential(FLOAT, ts, n / 2, float_native=True) + mixed)
    if path == "/classic":
        cumulative = 0
        hist = wire.uint(1, sum(CUSTOM_COUNTS) * n) + wire.double(2, CUSTOM_SUM * n)
        for bound, count in zip((*CUSTOM_BOUNDS, float("inf")), CUSTOM_COUNTS):
            cumulative += count * n
            hist += wire.message(3, wire.uint(1, cumulative) + wire.double(2, bound))
        return family(CLASSIC, 4, wire.message(7, hist) + wire.uint(6, ts))
    raise ValueError(f"unknown exposition path {path}")


def config(mode, scrape_port, relay_port):
    convert = "true" if mode == "rw2" else "false"
    return f"""global:
  scrape_interval: 500ms
  scrape_timeout: 400ms
  scrape_protocols: [PrometheusProto]
scrape_configs:
  - job_name: sender-native
    metrics_path: /native
    scrape_native_histograms: true
    track_timestamps_staleness: false
    static_configs:
      - targets: ["127.0.0.1:{scrape_port}"]
        labels: {{instance: fixture}}
  - job_name: sender-classic
    metrics_path: /classic
    scrape_native_histograms: true
    track_timestamps_staleness: false
    convert_classic_histograms_to_nhcb: {convert}
    static_configs:
      - targets: ["127.0.0.1:{scrape_port}"]
        labels: {{instance: fixture}}
remote_write:
  - url: http://127.0.0.1:{relay_port}/api/v1/write
    protobuf_message: {PROTOS[mode]}
    send_native_histograms: true
    queue_config:
      min_shards: 1
      max_shards: 1
      batch_send_deadline: 250ms
    write_relabel_configs:
      - source_labels: [__name__]
        regex: sender_.+
        action: keep
"""


def v2_sample(data):
    return wire.decode(data, {
        1: ("value", 1, wire.bits, wire.ZERO),
        2: ("timestamp_ms", 0, wire.signed, 0),
        3: ("start_timestamp_ms", 0, wire.signed, 0),
    })


def v2_histogram(data):
    # Fields 1–16 have the same shape as sampled remote read. Field 17 is RW2-only.
    common = bytearray()
    start = 0
    for tag, kind, raw in wire.fields(data):
        if tag == 17 and kind == 0:
            start = wire.signed(raw)
        elif kind == 0:
            common += wire.uint(tag, raw)
        elif kind == 1:
            common += wire.varint(tag << 3 | 1) + raw
        else:
            common += wire.message(tag, raw)
    return {**wire.read_histogram(common), "start_timestamp_ms": start}


def decode_request(mode, body):
    raw = wire.unsnappy(body)
    if mode == "rw1":
        # v1 can carry separate metadata requests in addition to samples.
        return wire.decode(raw, {
            1: ("series", 2, wire.timeseries, []),
            3: ("metadata", 2, bytes.hex, []),
        })
    batch = wire.decode(raw, {
        4: ("symbols", 2, wire.text, []), 5: ("series", 2, bytes, []),
    })
    symbols = batch["symbols"]
    if not symbols or symbols[0] != "":
        raise ValueError("RW2 symbols must begin with the empty string")
    result = []
    for data in batch["series"]:
        row = wire.decode(data, {
            1: ("labels_refs", 0, wire.identity, []),
            2: ("samples", 2, v2_sample, []),
            3: ("histograms", 2, v2_histogram, []),
            5: ("metadata", 2, bytes.hex, None),
        })
        refs = row.pop("labels_refs")
        if not refs or len(refs) % 2 or max(refs) >= len(symbols):
            raise ValueError("invalid RW2 labels_refs")
        row["labels"] = [[symbols[name], symbols[value]] for name, value in zip(refs[::2], refs[1::2])]
        if [name for name, _ in row["labels"]] != sorted({name for name, _ in row["labels"]}):
            raise ValueError("unsorted or duplicate RW2 label names")
        if row["samples"] and row["histograms"]:
            raise ValueError("RW2 TimeSeries contains both floats and histograms")
        result.append(row)
    return {"series": result, "symbols": symbols}


def expected_series(mode):
    series = {(name, None) for name in names(mode) if name != CLASSIC + "_bucket"}
    if mode == "rw1":
        series.update((CLASSIC + "_bucket", bound) for bound in (*CUSTOM_BOUNDS, float("inf")))
    return series


def series_selector(labels):
    labels = dict(labels)
    bound = float(labels["le"]) if "le" in labels else None
    return labels["__name__"], bound


def known_sample(name, bound, stage):
    n = stage + 1
    if name == GAUGE:
        return 12.5 + stage
    if name == MIXED:
        return -2.5 + stage
    if name == CLASSIC + "_count":
        return sum(CUSTOM_COUNTS) * n
    if name == CLASSIC + "_sum":
        return CUSTOM_SUM * n
    end = (*CUSTOM_BOUNDS, float("inf")).index(bound)
    return sum(CUSTOM_COUNTS[:end + 1]) * n


def span_counts(spans, packed, floating):
    """Expand spans to occupied indexes. Keep sparse-array representation in the raw evidence."""
    index, last, offset = 0, 0, 0
    buckets = {}
    for span in spans:
        index += span["offset"]
        for _ in range(span["length"]):
            value = packed[offset]
            offset += 1
            last = struct.unpack(">d", bytes.fromhex(value[2:]))[0] if floating else last + value
            if last:
                buckets[index] = last
            index += 1
    if offset != len(packed):
        raise ValueError("histogram spans do not cover their bucket array")
    return buckets


def check_point(name, bound, stage, kind, point):
    """Independent fixture oracle, including the NHCB overflow bucket."""
    want_hist = name in (EXP, FLOAT, CLASSIC) or (name == MIXED and stage >= 2)
    if (kind == "histograms") != want_hist:
        raise ValueError(f"{name} stage {stage}: expected {'histogram' if want_hist else 'float'}, got {kind}")
    if not want_hist:
        if point["value"] != bits(known_sample(name, bound, stage)):
            raise ValueError(f"{name} stage {stage}: wrong float value {point}")
        return
    custom, floating = name == CLASSIC, name == FLOAT
    n = stage + 1
    if floating:
        n /= 2
    def count_fields(key, count):
        return {key + "_int": None if floating else count,
                key + "_float": bits(count) if floating else None}
    expected = {
        "schema": -53 if custom else 0,
        "custom_values": [bits(x) for x in CUSTOM_BOUNDS] if custom else [],
        "sum": bits((CUSTOM_SUM if custom else EXP_SUM) * n),
        "zero_threshold": bits(0 if custom else 0.125),
        **count_fields("count", (sum(CUSTOM_COUNTS) if custom else 10) * n),
        **count_fields("zero_count", 0 if custom else 2 * n),
    }
    for key, value in expected.items():
        if point[key] != value:
            raise ValueError(f"{name} stage {stage}: {key} expected {value}, got {point[key]}")
    array = "counts" if floating else "deltas"
    other = "deltas" if floating else "counts"
    pos = span_counts(point["positive_spans"], point[f"positive_{array}"], floating)
    neg = span_counts(point["negative_spans"], point[f"negative_{array}"], floating)
    expected_pos = ({i: count * n for i, count in enumerate(CUSTOM_COUNTS) if count}
                    if custom else {0: 3 * n, 3: 4 * n})
    expected_neg = {} if custom else {1: n}
    if pos != expected_pos or neg != expected_neg or point[f"positive_{other}"] or point[f"negative_{other}"]:
        raise ValueError(f"{name} stage {stage}: unexpected buckets {pos}, {neg}")
