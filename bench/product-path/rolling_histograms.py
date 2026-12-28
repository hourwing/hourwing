"""Opt-in RW1 native histogram checks across a local dual-binary rolling upgrade.

Intended ONLY for explicitly compatible Hourwing builds that both support Prometheus Remote Write
1.0 exponential native histograms (`schema = 0`) and PromQL raw matrix native histogram readback
(`docs/compatibility.md`). Compatibility is never guessed from version strings and builds are
always supplied by the caller: binary identity is recorded from SHA-256 digests, raw `--version`
text, and each node's runtime `raft.build` report. A same-binary rolling restart is rejected and
cannot count as dual-binary evidence. Only direct 3-node loopback mode is supported (`--gateway`
is rejected).

Uses Prometheus Remote Write 1.0 protobuf + Snappy framing (reusing `wire.py`) with an isolated
metric (`rolling_upgrade_native_histogram`) and synthetic local non-sensitive identifiers. After
each HTTP 204 write confirmation on FROM, after every node replacement converges, and on the
settled final TO cluster, it appends the confirmed points to a cumulative ledger and verifies
every confirmed series and raw point (timestamp, labels, bucket boundaries/kinds/counts, total
count, and sum) via unaggregated PromQL raw matrix queries on all three nodes.
"""

import http.client
import json
import math
import socket
import struct
import time
from urllib.parse import urlencode

from rolling_exemplars import (
    expected_stage_names,
    unique_keys,
    validate_binary_pair as _validate_exemplar_pair,
    verify_stage_metadata,
)
from wire import field, snappy_literal, varint

ENCODING = 'rw1-schema0-int'
METRIC = 'rolling_upgrade_native_histogram'
SERVICE_NAME = 'rolling-histograms'
INSTANCE_ID = 'probe-local'
TIMEOUT_S = 10.0
STEP_SECONDS = 10
EVAL_OFFSET_S = 20
MIN_RANGE_S = 300
EXPECTED_NODE_COUNT = 3
BODY_PREVIEW_LIMIT = 400
HEX_DIGITS = frozenset('0123456789abcdefABCDEF')
RW1_HEADERS = {
    'Content-Encoding': 'snappy',
    'Content-Type': 'application/x-protobuf',
    'X-Prometheus-Remote-Write-Version': '0.1.0',
}


def _is_sha256(value):
    return isinstance(value, str) and len(value) == 64 and all(c in HEX_DIGITS for c in value)


def _is_number(value):
    return type(value) in (int, float) and math.isfinite(value)


def _canonical_labels(labels):
    return tuple(sorted(labels.items()))


def _format_labels(labels):
    inner = ','.join(f'{k}={json.dumps(v)}' for k, v in sorted(labels.items()))
    return '{' + inner + '}'


def _normalize_headers(headers):
    if not isinstance(headers, dict):
        return {}
    return {str(k).lower(): str(v) for k, v in headers.items()}


def validate_binary_pair(from_binary, to_binary, *, gateway=False):
    """Reuse rolling_exemplars binary-pair checks for direct 3-node native histogram runs."""
    raw_issues = _validate_exemplar_pair(from_binary, to_binary, gateway=gateway)
    return [
        issue.replace('--check-exemplars', '--check-native-histograms')
             .replace('exemplar', 'native histogram')
        for issue in raw_issues
    ]


def zigzag(value):
    """Protobuf ZigZag encoding for signed integers (sint32/sint64)."""
    return (value << 1) if value >= 0 else ((-value) << 1) - 1


def zigzag_decode(value):
    """Protobuf ZigZag decoding for unsigned varints into signed integers."""
    return (value >> 1) ^ -(value & 1)


def exponential_bound(index):
    """Exact upper boundary of schema-0 exponential bucket `index`: 2^index."""
    return math.ldexp(1.0, index)


def _sparse_buckets(spans, deltas):
    """Expand spans + integer deltas into (bucket_index, count) pairs with validation."""
    if not isinstance(spans, list) or not isinstance(deltas, list):
        raise ValueError('spans and deltas must be lists')
    indices = []
    end = 0
    for i, span in enumerate(spans):
        offset = span['offset']
        length = span['length']
        if type(offset) is not int or type(length) is not int or length < 0:
            raise ValueError(f'invalid bucket span: {span!r}')
        if offset < 0 and i != 0:
            raise ValueError(f'negative non-initial bucket span offset: {span!r}')
        start = end + offset
        end = start + length
        indices.extend(range(start, end))
    if len(indices) != len(deltas):
        raise ValueError(
            f'span bucket count ({len(indices)}) disagrees with delta count ({len(deltas)})')
    out = []
    running = 0
    for idx, delta in zip(indices, deltas):
        if type(delta) is not int:
            raise ValueError(f'non-integer bucket delta: {delta!r}')
        running += delta
        if running < 0:
            raise ValueError(f'negative bucket count at index {idx}: {running}')
        out.append((idx, running))
    return out


def validate_histogram(hist):
    """Validate a schema-0 integer-count exponential native histogram before wire encoding."""
    if not isinstance(hist, dict):
        raise ValueError('histogram must be a dict')
    if hist.get('schema') != 0:
        raise ValueError(f"only schema 0 is supported, got {hist.get('schema')!r}")
    zero_threshold = hist.get('zero_threshold')
    if not _is_number(zero_threshold) or zero_threshold < 0.0:
        raise ValueError(f'invalid zero_threshold: {zero_threshold!r}')
    count = hist.get('count')
    zero_count = hist.get('zero_count')
    if type(count) is not int or count < 0:
        raise ValueError(f'invalid integer count: {count!r}')
    if type(zero_count) is not int or zero_count < 0:
        raise ValueError(f'invalid integer zero_count: {zero_count!r}')
    total_sum = hist.get('sum')
    if not _is_number(total_sum):
        raise ValueError(f'invalid finite sum: {total_sum!r}')
    reset_hint = hist.get('reset_hint', 0)
    if type(reset_hint) is not int or reset_hint not in (0, 1, 2, 3):
        raise ValueError(f'invalid reset_hint: {reset_hint!r}')

    neg = _sparse_buckets(hist.get('negative_spans', []), hist.get('negative_deltas', []))
    pos = _sparse_buckets(hist.get('positive_spans', []), hist.get('positive_deltas', []))
    bucket_total = zero_count + sum(c for _, c in neg) + sum(c for _, c in pos)
    if bucket_total != count:
        raise ValueError(f'histogram count {count} disagrees with bucket total {bucket_total}')
    for side_name, pairs in (('negative', neg), ('positive', pos)):
        for idx, bcount in pairs:
            if bcount > 0 and exponential_bound(idx) <= zero_threshold:
                raise ValueError(
                    f'populated {side_name} bucket {idx} lies inside zero_threshold '
                    f'{zero_threshold}')
    return neg, pos


def expected_buckets(hist):
    """Compute exact PromQL JSON `[kind, lower, upper, count]` buckets for a schema-0 histogram.

    Matches Hourwing's `Histogram::buckets` and `write_wire_histogram`:
      - kind 1: `[lower, upper)` for negative buckets (ascending value order)
      - kind 3: `[-zero_threshold, zero_threshold]` for populated zero bucket
      - kind 0: `(lower, upper]` for positive buckets (ascending value order)
    """
    neg, pos = validate_histogram(hist)
    zero_threshold = float(hist['zero_threshold'])
    buckets = []

    neg_buckets = []
    for idx, bcount in neg:
        if bcount == 0:
            continue
        lower = -exponential_bound(idx)
        upper = -exponential_bound(idx - 1)
        if upper < 0.0 and upper > -zero_threshold:
            upper = -zero_threshold
        neg_buckets.append([1, lower, upper, float(bcount)])
    neg_buckets.reverse()
    buckets.extend(neg_buckets)

    if hist['zero_count'] > 0:
        buckets.append([3, -zero_threshold, zero_threshold, float(hist['zero_count'])])

    for idx, bcount in pos:
        if bcount == 0:
            continue
        lower = exponential_bound(idx - 1)
        if lower > 0.0 and lower < zero_threshold:
            lower = zero_threshold
        upper = exponential_bound(idx)
        buckets.append([0, lower, upper, float(bcount)])

    return buckets


def _encode_span(span):
    return b'\x08' + varint(zigzag(span['offset'])) + b'\x10' + varint(span['length'])


def encode_histogram_sample(timestamp_ms, hist):
    """Encode one prompb.Histogram message body (schema 0, integer counts)."""
    if type(timestamp_ms) is not int or timestamp_ms < 0:
        raise ValueError(f'invalid millisecond timestamp: {timestamp_ms!r}')
    validate_histogram(hist)
    out = bytearray()
    out += b'\x08' + varint(hist['count'])
    out += b'\x19' + struct.pack('<d', float(hist['sum']))
    out += b'\x20' + varint(zigzag(hist['schema']))
    out += b'\x29' + struct.pack('<d', float(hist['zero_threshold']))
    out += b'\x30' + varint(hist['zero_count'])
    for span in hist.get('negative_spans', []):
        out += field(8, _encode_span(span))
    neg_deltas = hist.get('negative_deltas', [])
    if neg_deltas:
        out += field(9, b''.join(varint(zigzag(d)) for d in neg_deltas))
    for span in hist.get('positive_spans', []):
        out += field(11, _encode_span(span))
    pos_deltas = hist.get('positive_deltas', [])
    if pos_deltas:
        out += field(12, b''.join(varint(zigzag(d)) for d in pos_deltas))
    out += b'\x70' + varint(hist.get('reset_hint', 0))
    out += b'\x78' + varint(timestamp_ms)
    return bytes(out)


def build_rw1_payload(points):
    """Encode stage native histogram points into a Snappy-framed RW1 WriteRequest."""
    grouped = {}
    order = []
    for point in points:
        key = _canonical_labels(point['series_labels'])
        if key not in grouped:
            grouped[key] = []
            order.append(key)
        grouped[key].append(point)

    raw = bytearray()
    for key in order:
        series = bytearray()
        for label_k, label_v in key:
            series += field(1, field(1, label_k.encode('utf-8'))
                            + field(2, label_v.encode('utf-8')))
        for point in sorted(grouped[key], key=lambda item: item['timestamp_ms']):
            series += field(4, encode_histogram_sample(point['timestamp_ms'], point['histogram']))
        raw += field(1, bytes(series))
    return snappy_literal(bytes(raw))


def stage_points(stage_index, stage_name, timestamp_s):
    """Distinguishable RW1 schema-0 histograms for one stage: one shared + one stage series.

    Every stage shifts both bucket boundaries (negative, zero, and multi-span positive buckets
    with a span gap and negative delta) and numeric counts/sums, using exact dyadic floats and
    sub-second raw timestamps (.25 s and .5 s) distinct from integer PromQL evaluation times.
    """
    neg_count = 1 + stage_index
    shared_zero = 2 + stage_index
    b0 = 3 + stage_index
    b1 = 6 + 2 * stage_index
    b3 = 1 + stage_index
    shared_count = neg_count + shared_zero + b0 + b1 + b3
    shared_sum = (
        b0 * 0.75 * exponential_bound(stage_index)
        + b1 * 0.75 * exponential_bound(stage_index + 1)
        + b3 * 0.75 * exponential_bound(stage_index + 3)
        - neg_count * 0.75 * exponential_bound(stage_index)
    )
    shared_hist = {
        'schema': 0,
        'zero_threshold': 0.25 if stage_index % 2 == 0 else 0.5,
        'count': shared_count,
        'zero_count': shared_zero,
        'sum': shared_sum,
        'reset_hint': 1 if stage_index == 0 else 2,
        'negative_spans': [{'offset': stage_index, 'length': 1}],
        'negative_deltas': [neg_count],
        'positive_spans': [
            {'offset': stage_index, 'length': 2},
            {'offset': 1, 'length': 1},
        ],
        'positive_deltas': [b0, b1 - b0, b3 - b1],
    }

    stage_zero = 1 + stage_index
    p0 = 2 + stage_index
    p1 = 5 + stage_index
    p3 = 2 + 2 * stage_index
    stage_count = stage_zero + p0 + p1 + p3
    stage_sum = (
        p0 * 0.75 * exponential_bound(stage_index + 1)
        + p1 * 0.75 * exponential_bound(stage_index + 2)
        + p3 * 0.75 * exponential_bound(stage_index + 4)
    )
    stage_hist = {
        'schema': 0,
        'zero_threshold': 0.5 if stage_index % 2 == 0 else 0.25,
        'count': stage_count,
        'zero_count': stage_zero,
        'sum': stage_sum,
        'reset_hint': 3,
        'negative_spans': [],
        'negative_deltas': [],
        'positive_spans': [
            {'offset': stage_index + 1, 'length': 2},
            {'offset': 1, 'length': 1},
        ],
        'positive_deltas': [p0, p1 - p0, p3 - p1],
    }

    specs = [
        (0, 'shared', timestamp_s * 1000 + 250, shared_hist),
        (1, stage_name, timestamp_s * 1000 + 500, stage_hist),
    ]
    points = []
    for slot, stream, ts_ms, hist in specs:
        buckets = expected_buckets(hist)
        points.append({
            'stage': stage_name,
            'stage_index': stage_index,
            'slot': slot,
            'stream': stream,
            'timestamp_ms': ts_ms,
            'timestamp_s': ts_ms / 1000.0,
            'series_labels': {
                '__name__': METRIC,
                'instance': INSTANCE_ID,
                'job': SERVICE_NAME,
                'stream': stream,
            },
            'histogram': hist,
            'expected_count': float(hist['count']),
            'expected_sum': float(hist['sum']),
            'expected_buckets': buckets,
        })
    return points


def http_call(port, method, path, body=None, headers=None, timeout=TIMEOUT_S):
    """Single loopback HTTP request returning (status, lowercase_headers, body_bytes)."""
    conn = http.client.HTTPConnection('127.0.0.1', port, timeout=timeout)
    try:
        conn.request(method, path, body, headers or {})
        reply = conn.getresponse()
        resp_headers = {}
        for key, value in reply.getheaders():
            lower = key.lower()
            if lower in resp_headers:
                resp_headers[lower] = f'{resp_headers[lower]}, {value}'
            else:
                resp_headers[lower] = value
        return reply.status, resp_headers, reply.read()
    finally:
        conn.close()


def verify_rw1_write(status, headers, body, elapsed_s, timeout_s=TIMEOUT_S):
    """Strictly verify an RW1 write confirmation. Any non-204, body, warning, or timeout fails."""
    if elapsed_s >= timeout_s or status in (408, 504):
        return 'timeout', [f'RW1 write timed out (status={status}, elapsed={elapsed_s:.3f}s)']
    norm = _normalize_headers(headers)
    if norm.get('warning'):
        return 'warning', [f"RW1 write returned Warning header: {norm['warning']!r}"]
    if status != 204:
        preview = body.decode(errors='replace')[:200]
        return 'error', [f'RW1 write returned HTTP {status}: {preview}']
    if body:
        preview = body.decode(errors='replace')[:200]
        return 'error', [f'RW1 write returned non-empty HTTP 204 body: {preview}']
    return 'ok', []


def _parse_label_dict(raw, field_name):
    if not isinstance(raw, dict):
        return None, f'{field_name} is not an object'
    for key, val in raw.items():
        if not isinstance(key, str) or not isinstance(val, str):
            return None, f'{field_name} has non-string entry'
    return raw, None


def _parse_prom_float(raw, field_name):
    if not isinstance(raw, str):
        return None, f'{field_name} is not a string: {raw!r}'
    try:
        val = float(raw)
    except ValueError:
        return None, f'{field_name} is not parseable as float: {raw!r}'
    if not math.isfinite(val):
        return None, f'{field_name} is not finite: {raw!r}'
    return val, None


def _parse_histogram_json(raw):
    if not isinstance(raw, dict):
        return None, f'histogram sample is not an object: {type(raw).__name__}'
    expected_keys = {'count', 'sum', 'buckets'}
    if set(raw.keys()) != expected_keys:
        return None, (f'histogram sample keys {sorted(raw.keys())} != '
                      f'{sorted(expected_keys)}')
    count, err = _parse_prom_float(raw['count'], 'histogram count')
    if err:
        return None, err
    total_sum, err = _parse_prom_float(raw['sum'], 'histogram sum')
    if err:
        return None, err
    raw_buckets = raw['buckets']
    if not isinstance(raw_buckets, list) or not raw_buckets:
        return None, f'histogram buckets must be a non-empty list, got {raw_buckets!r}'
    parsed_buckets = []
    for idx, entry in enumerate(raw_buckets):
        if not isinstance(entry, list) or len(entry) != 4:
            return None, f'histogram bucket[{idx}] is not a 4-element array: {entry!r}'
        kind = entry[0]
        if type(kind) is not int or kind not in (0, 1, 2, 3):
            return None, f'histogram bucket[{idx}] has invalid boundary kind: {kind!r}'
        lower, err = _parse_prom_float(entry[1], f'histogram bucket[{idx}] lower')
        if err:
            return None, err
        upper, err = _parse_prom_float(entry[2], f'histogram bucket[{idx}] upper')
        if err:
            return None, err
        bcount, err = _parse_prom_float(entry[3], f'histogram bucket[{idx}] count')
        if err:
            return None, err
        parsed_buckets.append([kind, lower, upper, bcount])
    return (count, total_sum, parsed_buckets), None


def verify_matrix(status, headers, body, expected_points, eval_time_s, elapsed_s,
                  timeout_s=TIMEOUT_S):
    """Strictly verify an unaggregated PromQL raw matrix reply against all confirmed histograms."""
    if not expected_points:
        return 'error', ['no confirmed native histograms expected for matrix verification']
    if elapsed_s >= timeout_s or status in (408, 504):
        return 'timeout', [f'PromQL matrix query timed out (status={status}, '
                           f'elapsed={elapsed_s:.3f}s)']
    norm = _normalize_headers(headers)
    if norm.get('warning'):
        return 'warning', [f"PromQL matrix query returned Warning header: {norm['warning']!r}"]
    try:
        doc = json.loads(body, object_pairs_hook=unique_keys)
    except (UnicodeDecodeError, ValueError) as error:
        if status != 200:
            preview = body.decode(errors='replace')[:200]
            return 'error', [f'PromQL matrix query returned HTTP {status}: {preview}']
        return 'error', [f'PromQL matrix query returned invalid JSON: {error}']
    if not isinstance(doc, dict):
        return 'error', ['PromQL matrix query response is not a JSON object']
    if doc.get('errorType') == 'timeout':
        return 'timeout', [f"PromQL matrix query returned timeout error: {doc.get('error')}"]
    if status != 200 or doc.get('status') != 'success':
        return 'error', [f'PromQL matrix query failed (status={status}, '
                         f'body_status={doc.get("status")}, error={doc.get("error")})']
    if doc.get('error') is not None:
        return 'error', [f"PromQL matrix query returned error field: {doc.get('error')!r}"]

    warnings = doc.get('warnings')
    if warnings is not None:
        if not isinstance(warnings, list):
            return 'error', [f'PromQL matrix warnings field is not a list: {warnings!r}']
        if warnings:
            return 'warning', [f'PromQL matrix query returned warnings: {warnings}']

    data = doc.get('data')
    if not isinstance(data, dict):
        return 'error', [f'PromQL matrix data is not an object: {type(data).__name__}']
    if data.get('resultType') != 'matrix':
        return 'error', [f"PromQL query returned resultType={data.get('resultType')!r}, "
                         "expected 'matrix'"]
    rows = data.get('result')
    if not isinstance(rows, list):
        return 'error', [f'PromQL matrix result is not a list: {type(rows).__name__}']

    expected_by_series = {}
    for point in expected_points:
        key = _canonical_labels(point['series_labels'])
        expected_by_series.setdefault(key, {})[point['timestamp_ms']] = point

    if not rows:
        return 'missing', [f'PromQL matrix returned empty result; expected '
                           f'{len(expected_by_series)} series']

    issues = []
    categories = set()
    seen_series = {}
    for row in rows:
        if not isinstance(row, dict):
            return 'error', ['PromQL matrix result row is not a JSON object']
        labels, err = _parse_label_dict(row.get('metric'), 'metric')
        if err:
            return 'error', [f'PromQL matrix {err}']
        if 'values' in row or 'value' in row:
            categories.add('wrong_type')
            issues.append(f'PromQL matrix row {_format_labels(labels)} degraded to float values')
        if 'histogram' in row:
            categories.add('wrong_type')
            issues.append(f'PromQL matrix row {_format_labels(labels)} carried instant histogram '
                          'instead of matrix histograms')
        hist_points = row.get('histograms')
        if not isinstance(hist_points, list):
            categories.add('wrong_type')
            issues.append(f'PromQL matrix row {_format_labels(labels)} missing histograms array')
            continue

        key = _canonical_labels(labels)
        if key in seen_series:
            categories.add('duplicate')
            issues.append(f'PromQL matrix returned duplicate series {_format_labels(labels)}')
            continue
        if key not in expected_by_series:
            categories.add('wrong_labels')
            issues.append(f'PromQL matrix returned unexpected series {_format_labels(labels)}')
            continue
        seen_series[key] = labels

        expected_series = expected_by_series[key]
        observed = {}
        prev_ts_ms = None
        for idx, entry in enumerate(hist_points):
            if not isinstance(entry, list) or len(entry) != 2:
                return 'error', [f'PromQL matrix {_format_labels(labels)} point[{idx}] is not a '
                                 '2-element tuple']
            raw_ts, raw_hist = entry
            if not _is_number(raw_ts):
                return 'error', [f'PromQL matrix {_format_labels(labels)} point[{idx}] invalid '
                                 f'timestamp: {raw_ts!r}']
            if raw_ts == eval_time_s:
                categories.add('wrong_timestamp')
                issues.append(f'PromQL matrix {_format_labels(labels)} point[{idx}] returned '
                              f'evaluation timestamp {eval_time_s} instead of raw sample time')
                continue
            ts_ms = round(raw_ts * 1000)
            if raw_ts != ts_ms / 1000.0:
                categories.add('wrong_timestamp')
                issues.append(f'PromQL matrix {_format_labels(labels)} point[{idx}] non-exact '
                              f'millisecond timestamp: {raw_ts!r}')
                continue
            if prev_ts_ms is not None and ts_ms < prev_ts_ms:
                categories.add('wrong_timestamp')
                issues.append(f'PromQL matrix {_format_labels(labels)} timestamps out of order: '
                              f'{prev_ts_ms} -> {ts_ms}')
            prev_ts_ms = ts_ms
            if ts_ms in observed:
                categories.add('duplicate')
                issues.append(f'PromQL matrix {_format_labels(labels)} duplicate timestamp '
                              f'{ts_ms}')
                continue
            parsed, err = _parse_histogram_json(raw_hist)
            if err:
                categories.add('wrong_buckets' if 'bucket' in err else 'error')
                issues.append(f'PromQL matrix {_format_labels(labels)} at {ts_ms}: {err}')
                continue
            observed[ts_ms] = parsed

        for ts_ms, point in sorted(expected_series.items()):
            if ts_ms not in observed:
                categories.add('missing')
                issues.append(f"PromQL matrix missing point for stage {point['stage']} "
                              f"{_format_labels(labels)} at {ts_ms}")
                continue
            got_count, got_sum, got_buckets = observed[ts_ms]
            if got_count != point['expected_count']:
                categories.add('wrong_value')
                issues.append(f"PromQL matrix wrong count for stage {point['stage']} "
                              f"{_format_labels(labels)} at {ts_ms}: got {got_count}, "
                              f"expected {point['expected_count']}")
            if got_sum != point['expected_sum']:
                categories.add('wrong_value')
                issues.append(f"PromQL matrix wrong sum for stage {point['stage']} "
                              f"{_format_labels(labels)} at {ts_ms}: got {got_sum}, "
                              f"expected {point['expected_sum']}")
            exp_buckets = point['expected_buckets']
            if got_buckets != exp_buckets:
                categories.add('wrong_buckets')
                issues.append(f"PromQL matrix bucket mismatch for stage {point['stage']} "
                              f"{_format_labels(labels)} at {ts_ms}: got {got_buckets}, "
                              f"expected {exp_buckets}")

        for ts_ms in sorted(observed):
            if ts_ms not in expected_series:
                categories.add('extra')
                issues.append(f'PromQL matrix unexpected extra sample for {_format_labels(labels)} '
                              f'at {ts_ms}')

    for key, expected_series in sorted(expected_by_series.items()):
        if key not in seen_series:
            stages = ', '.join(sorted({p['stage'] for p in expected_series.values()}))
            categories.add('missing')
            issues.append(f'PromQL matrix missing series {_format_labels(dict(key))} '
                          f'(stages: {stages})')

    if not issues:
        return 'ok', []
    for priority in ('warning', 'wrong_type', 'duplicate', 'wrong_labels', 'wrong_timestamp',
                     'extra', 'wrong_buckets', 'wrong_value', 'error', 'missing'):
        if priority in categories:
            return priority, issues
    return 'error', issues


class NativeHistogramProbe:
    """Writes distinguishable RW1 schema-0 histograms per stage and checks cumulative readback."""

    def __init__(self, api, nodes, from_binary, to_binary, *, call=http_call,
                 clock=time.monotonic_ns, base_s=None, timeout_s=TIMEOUT_S, gateway=False):
        self.api = api
        self.nodes = sorted(nodes)
        self.from_binary = dict(from_binary) if isinstance(from_binary, dict) else {}
        self.to_binary = dict(to_binary) if isinstance(to_binary, dict) else {}
        self.call = call
        self.clock = clock
        self.base_s = int(time.time()) - 600 if base_s is None else int(base_s)
        self.timeout_s = float(timeout_s)
        self.gateway = bool(gateway)
        self.expected_stages = expected_stage_names(self.nodes)
        self.confirmed_points = []
        self.confirmed_stages = []
        self.stages = []
        self.events = []

    def _request(self, stage_name, op, node, port, method, path, body=None, headers=None):
        start_ns = self.clock()
        status, resp_headers, reply = None, {}, b''
        transport_error = None
        timed_out = False
        try:
            status, resp_headers, reply = self.call(
                port, method, path, body, headers, timeout=self.timeout_s)
            resp_headers = _normalize_headers(resp_headers)
        except (TimeoutError, socket.timeout) as error:
            timed_out = True
            transport_error = f'{type(error).__name__}: {error}'
        except (OSError, http.client.HTTPException) as error:
            transport_error = f'{type(error).__name__}: {error}'
        end_ns = self.clock()
        elapsed_s = max(0.0, (end_ns - start_ns) / 1e9)
        if elapsed_s >= self.timeout_s:
            timed_out = True
        event = {
            'stage': stage_name,
            'op': op,
            'node': node,
            'method': method,
            'path': path,
            'start_ns': start_ns,
            'end_ns': end_ns,
            'elapsed_s': round(elapsed_s, 4),
            'status': status,
            'content_type': resp_headers.get('content-type', ''),
            'warning': resp_headers.get('warning', ''),
            'transport_error': transport_error,
            'body_preview': reply.decode(errors='replace')[:BODY_PREVIEW_LIMIT],
        }
        return status, resp_headers, reply, elapsed_s, timed_out, transport_error, event

    def run_stage(self, stage_name, ports, *, write_node, replaced_node=None,
                  status_fn=None, builds_fn=None):
        """Execute one stage: RW1 write via write_node, then raw PromQL matrix check on all nodes."""
        stage_issues = []
        if stage_name in self.expected_stages:
            stage_index = self.expected_stages.index(stage_name)
        else:
            stage_index = len(self.stages)
            stage_issues.append(f'unexpected stage name: {stage_name}')
        if any(row['stage'] == stage_name for row in self.stages):
            stage_issues.append(f'duplicate stage execution: {stage_name}')

        timestamp_s = self.base_s + stage_index * STEP_SECONDS
        points = stage_points(stage_index, stage_name, timestamp_s)
        payload_bytes = build_rw1_payload(points)
        read_nodes = sorted(ports)

        cluster_version = None
        if status_fn is not None:
            try:
                status_data = status_fn()
                cluster_version = status_data['raft'].get('cluster_version')
            except (OSError, RuntimeError, KeyError, TypeError, ValueError) as error:
                stage_issues.append(f'cluster status unavailable: {error}')
        builds_report = None
        if builds_fn is not None:
            try:
                builds_report = builds_fn()
            except (OSError, RuntimeError, KeyError, TypeError, ValueError) as error:
                builds_report = f'unavailable: {error}'
        stage_issues.extend(verify_stage_metadata(builds_report, self.nodes, cluster_version))

        write_path = self.api + '/write'
        if write_node not in ports:
            write_outcome = 'error'
            write_issues = [f'write target node {write_node} not in running ports {read_nodes}']
            write_record = {
                'node': write_node,
                'path': write_path,
                'status': None,
                'warning': '',
                'outcome': write_outcome,
                'elapsed_s': 0.0,
                'body_preview': '',
                'issues': write_issues,
            }
        else:
            status, resp_headers, reply, elapsed_s, timed_out, transport_error, event = (
                self._request(
                    stage_name, 'rw1_write', write_node, ports[write_node], 'POST', write_path,
                    body=payload_bytes, headers=dict(RW1_HEADERS)))
            if timed_out:
                write_outcome = 'timeout'
                detail = transport_error or f'status={status}, elapsed={elapsed_s:.3f}s'
                write_issues = [f'RW1 write timed out on node {write_node}: {detail}']
            elif transport_error is not None:
                write_outcome = 'error'
                write_issues = [f'RW1 write uncertain on node {write_node}: {transport_error}']
            else:
                write_outcome, write_issues = verify_rw1_write(
                    status, resp_headers, reply, elapsed_s, self.timeout_s)
            event['outcome'] = write_outcome
            event['issues'] = write_issues
            self.events.append(event)
            write_record = {
                'node': write_node,
                'path': write_path,
                'status': status,
                'warning': event['warning'],
                'outcome': write_outcome,
                'elapsed_s': event['elapsed_s'],
                'body_preview': event['body_preview'],
                'issues': write_issues,
            }

        if write_record['outcome'] == 'ok':
            self.confirmed_points.extend(points)
            self.confirmed_stages.append(stage_name)
        else:
            stage_issues.extend(f'{stage_name}: {issue}' for issue in write_record['issues'])

        reads_report = []
        eval_time_s = None
        range_s = None
        if read_nodes != self.nodes:
            stage_issues.append(f'{stage_name}: expected readback on nodes {self.nodes}, '
                                f'got {read_nodes}')
        if not self.confirmed_points:
            stage_issues.append(f'{stage_name}: no confirmed native histograms available for '
                                'readback')
        else:
            min_ts_ms = min(p['timestamp_ms'] for p in self.confirmed_points)
            max_ts_ms = max(p['timestamp_ms'] for p in self.confirmed_points)
            eval_time_s = (max_ts_ms // 1000) + EVAL_OFFSET_S
            range_s = max(MIN_RANGE_S, eval_time_s - (min_ts_ms // 1000) + 60)
            query_expr = f'{METRIC}[{range_s}s]'
            query_path = self.api + '/query?' + urlencode({
                'query': query_expr,
                'time': eval_time_s,
            })
            for node in read_nodes:
                port = ports[node]
                q_status, q_headers, q_reply, q_elapsed, q_to, q_err, q_ev = self._request(
                    stage_name, 'query_matrix', node, port, 'GET', query_path)
                if q_to:
                    q_outcome = 'timeout'
                    q_issues = [f'PromQL matrix query timed out on node {node}: '
                                f'{q_err or f"status={q_status}, elapsed={q_elapsed:.3f}s"}']
                elif q_err is not None:
                    q_outcome = 'error'
                    q_issues = [f'PromQL matrix query transport error on node {node}: {q_err}']
                else:
                    q_outcome, q_issues = verify_matrix(
                        q_status, q_headers, q_reply, self.confirmed_points,
                        eval_time_s, q_elapsed, self.timeout_s)
                q_ev['outcome'] = q_outcome
                q_ev['issues'] = q_issues
                self.events.append(q_ev)

                if q_outcome != 'ok':
                    stage_issues.extend(f'{stage_name} node {node}: {issue}' for issue in q_issues)
                reads_report.append({
                    'node': node,
                    'matrix': {
                        'path': query_path,
                        'eval_time_s': eval_time_s,
                        'range_s': range_s,
                        'status': q_status,
                        'warning': q_ev['warning'],
                        'outcome': q_outcome,
                        'elapsed_s': q_ev['elapsed_s'],
                        'issues': q_issues,
                    },
                })

        record = {
            'index': stage_index,
            'stage': stage_name,
            'replaced_node': replaced_node,
            'timestamp_s': timestamp_s,
            'eval_time_s': eval_time_s,
            'range_s': range_s,
            'write_node': write_node,
            'read_nodes': read_nodes,
            'cluster_version': cluster_version,
            'builds': builds_report,
            'expected_points': points,
            'confirmed_total': len(self.confirmed_points),
            'write': write_record,
            'reads': reads_report,
            'issues': stage_issues,
        }
        self.stages.append(record)
        return record

    def report(self):
        """Compile the final audit verdict across binary identity, stages, and readbacks."""
        issues = []
        pair_issues = validate_binary_pair(self.from_binary, self.to_binary, gateway=self.gateway)
        issues.extend(pair_issues)
        if len(self.nodes) != EXPECTED_NODE_COUNT:
            issues.append(f'--check-native-histograms requires {EXPECTED_NODE_COUNT} direct nodes, '
                          f'got {self.nodes}')

        from_sha = self.from_binary.get('sha256')
        to_sha = self.to_binary.get('sha256')
        distinct = _is_sha256(from_sha) and _is_sha256(to_sha) and from_sha.lower() != to_sha.lower()
        if distinct:
            evidence_kind = 'dual_binary'
        elif _is_sha256(from_sha) and _is_sha256(to_sha):
            evidence_kind = 'same_binary_restart'
        else:
            evidence_kind = 'unknown'

        executed = [row['stage'] for row in self.stages]
        for expected in self.expected_stages:
            if expected not in executed:
                issues.append(f'unexecuted native histogram stage: {expected}')
            elif expected not in self.confirmed_stages:
                issues.append(f'stage {expected} had no confirmed native histogram write')
        known_positions = [self.expected_stages.index(s) for s in executed
                           if s in self.expected_stages]
        if known_positions != sorted(known_positions):
            issues.append(f'native histogram stages ran out of order: {executed}')

        for row in self.stages:
            issues.extend(row['issues'])

        return {
            'enabled': True,
            'ingress': 'gateway' if self.gateway else 'direct',
            'encoding': ENCODING,
            'metric': METRIC,
            'timeout_s': self.timeout_s,
            'evidence_kind': evidence_kind,
            'distinct_binaries': distinct,
            'from_binary': {
                'sha256': from_sha,
                'version': self.from_binary.get('version'),
            },
            'to_binary': {
                'sha256': to_sha,
                'version': self.to_binary.get('version'),
            },
            'nodes': self.nodes,
            'expected_stages': self.expected_stages,
            'confirmed_stages': list(self.confirmed_stages),
            'stages': self.stages,
            'issues': issues,
            'passed': not issues,
        }
