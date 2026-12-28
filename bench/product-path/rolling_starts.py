"""Opt-in RW2 observation-timestamp and counter start_timestamp checks across a rolling upgrade.

Intended ONLY for explicitly compatible Hourwing builds that both support Prometheus Remote Write
2.0 (`application/x-protobuf;proto=io.prometheus.write.v2.Request`) with per-sample
`start_timestamp`, HTTP 204 `X-Prometheus-Remote-Write-*-Written` receipt headers, raw
`/api/v1/export`, and PromQL `start_timestamp(...)` / `timestamp(...)` with the
`X-Prometheus-Use-Start-Timestamps` header (`docs/compatibility.md`).

Compatibility is never guessed from version strings and builds are always supplied by the caller:
binary identity is recorded from SHA-256 digests, raw `--version` text, and each node's runtime
`raft.build` report. A same-binary rolling restart is rejected and cannot count as dual-binary
evidence. Only direct 3-node loopback mode is supported (`--gateway` is rejected).

Product semantics for an unset `start_timestamp`:
  - On the RW2 wire (`io.prometheus.write.v2.Sample`), field 3 (`start_timestamp`) is omitted
    when unset (`0` ms); raw observation time `t0` (`timestamp_ms`) is NEVER substituted as a
    synthetic start timestamp.
  - When `X-Prometheus-Use-Start-Timestamps: true` (or omitted), Hourwing's PromQL
    `start_timestamp(<selector>)` returns `"0"` (0 ms) for an unset sample rather than
    fabricating `t0` or dropping the row.
  - When `X-Prometheus-Use-Start-Timestamps: false`, Hourwing's PromQL
    `start_timestamp(<selector>)` returns an empty vector `[]` while `timestamp(<selector>)`
    continues returning the exact raw observation millisecond timestamp.

Before the first replacement (`from`), after each node replacement converges (`step-1`..`step-3`),
and on the settled final `TO` cluster (`final`), this probe writes a small distinguishable batch of
RW2 scalar samples on an isolated metric (`rolling_upgrade_rw2_start_total`):
  1. `stream="shared_reset"` — the same series across all five stages with a distinct changing
     `start_timestamp` at every stage (catching overwrite, drop, or last-sample-only bugs).
  2. `stream="unset_control"` — an independent control series across all five stages with an
     unset (`0`) `start_timestamp` (catching fabricated `t0` or cross-series contamination).
  3. `stream="<stage>"` — a per-stage isolated series verifying cross-tablet persistence.

After each confirmed HTTP 204 receipt with exact `Samples-Written` / `Histograms-Written` /
`Exemplars-Written` headers, it verifies on all three nodes:
  - cumulative raw `/api/v1/export` (exact labels, millisecond observation timestamps, float values);
  - cumulative per-stage `start_timestamp(...)` and `timestamp(...)` queries at shifted evaluation
    times (`eval_ms != timestamp_ms`) with `X-Prometheus-Use-Start-Timestamps: true`;
  - a disabled-header control (`X-Prometheus-Use-Start-Timestamps: false`) returning `[]`.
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
    verify_export as _verify_export_body,
    verify_stage_metadata,
)
from rolling_histograms import http_call
from wire import field, snappy_literal, varint

ENCODING = 'rw2-scalar-start-timestamps'
METRIC = 'rolling_upgrade_rw2_start_total'
SERVICE_NAME = 'rolling-starts'
INSTANCE_ID = 'probe-local'
TIMEOUT_S = 10.0
STEP_MS = 10_000
EVAL_OFFSET_MS = 250
PROMQL_LOOKBACK_MS = 300_000
EXPECTED_NODE_COUNT = 3
BODY_PREVIEW_LIMIT = 400
HEX_DIGITS = frozenset('0123456789abcdefABCDEF')

RW2_CONTENT_TYPE = 'application/x-protobuf;proto=io.prometheus.write.v2.Request'
RW2_HEADERS = {
    'Content-Encoding': 'snappy',
    'Content-Type': RW2_CONTENT_TYPE,
    'X-Prometheus-Remote-Write-Version': '2.0.0',
}

RW2_SAMPLES_HEADER = 'x-prometheus-remote-write-samples-written'
RW2_HISTOGRAMS_HEADER = 'x-prometheus-remote-write-histograms-written'
RW2_EXEMPLARS_HEADER = 'x-prometheus-remote-write-exemplars-written'
START_TS_HEADER = 'X-Prometheus-Use-Start-Timestamps'
UNSET_START_TIMESTAMP_MS = 0
UNSET_START_SEMANTICS = 'omitted_on_wire_readback_zero_under_enabled_header'

SHARED_RESET_VALUES = (10.5, 2.25, 3.5, 4.75, 5.25)


def _is_sha256(value):
    return isinstance(value, str) and len(value) == 64 and all(c in HEX_DIGITS for c in value)


def _is_number(value):
    return type(value) in (int, float) and math.isfinite(value)


def _canonical_labels(labels):
    return tuple(sorted(labels.items()))


def _dropped_name_labels(labels):
    return {k: v for k, v in labels.items() if k != '__name__'}


def _format_labels(labels):
    inner = ','.join(f'{k}={json.dumps(v)}' for k, v in sorted(labels.items()))
    return '{' + inner + '}'


def _normalize_headers(headers):
    if not isinstance(headers, dict):
        return {}
    return {str(k).lower(): str(v) for k, v in headers.items()}


def _parse_label_dict(raw, field_name):
    if not isinstance(raw, dict):
        return None, f'{field_name} is not an object'
    for key, val in raw.items():
        if not isinstance(key, str) or not isinstance(val, str):
            return None, f'{field_name} has non-string entry'
    return raw, None


def _parse_nonneg_int_header(raw):
    """Parse one strict base-10 non-negative integer HTTP header value (rejects duplicates)."""
    if not isinstance(raw, str):
        return None
    stripped = raw.strip()
    if not stripped or not stripped.isascii() or not stripped.isdigit():
        return None
    if len(stripped) > 1 and stripped.startswith('0'):
        return None
    return int(stripped)


def format_wire_seconds(ms):
    """Format millisecond timestamp into Hourwing's shortest decimal seconds wire spelling."""
    if type(ms) is not int:
        raise ValueError(f'millisecond timestamp must be int, got {ms!r}')
    sign = '-' if ms < 0 else ''
    abs_ms = abs(ms)
    secs, frac = divmod(abs_ms, 1000)
    if frac == 0:
        return f'{sign}{secs}'
    if frac % 100 == 0:
        return f'{sign}{secs}.{frac // 100}'
    if frac % 10 == 0:
        return f'{sign}{secs}.{frac // 10:02d}'
    return f'{sign}{secs}.{frac:03d}'


def validate_binary_pair(from_binary, to_binary, *, gateway=False):
    """Reuse rolling_exemplars binary-pair checks for direct 3-node RW2 start-timestamp runs."""
    raw_issues = _validate_exemplar_pair(from_binary, to_binary, gateway=gateway)
    return [
        issue.replace('--check-exemplars', '--check-start-timestamps')
             .replace('exemplar', 'start timestamp')
        for issue in raw_issues
    ]


def validate_rw2_point(point):
    """Validate one RW2 scalar sample descriptor before protobuf encoding."""
    if not isinstance(point, dict):
        raise ValueError('RW2 point must be a dict')
    labels, err = _parse_label_dict(point.get('series_labels'), 'series_labels')
    if err:
        raise ValueError(err)
    if '__name__' not in labels:
        raise ValueError('RW2 series_labels missing __name__')
    for key, val in labels.items():
        if not key or not val:
            raise ValueError(f'RW2 label name/value must be non-empty: {key!r}={val!r}')
    ts_ms = point.get('timestamp_ms')
    if type(ts_ms) is not int or ts_ms <= 0:
        raise ValueError(f'RW2 timestamp_ms must be positive int, got {ts_ms!r}')
    start_ms = point.get('start_timestamp_ms')
    if type(start_ms) is not int or start_ms < 0:
        raise ValueError(f'RW2 start_timestamp_ms must be non-negative int, got {start_ms!r}')
    val = point.get('sample_value')
    if not _is_number(val):
        raise ValueError(f'RW2 sample_value must be finite number, got {val!r}')


def build_rw2_payload(points):
    """Encode scalar points into a Snappy-framed `io.prometheus.write.v2.Request`.

    Follows Hourwing's RW2 decoder (`hourwing-remote/src/v2.rs`) and `rw2.rs`:
      - Request field 4 (`repeated string symbols`): unique symbols starting with `""` at index 0.
      - Request field 5 (`repeated TimeSeries timeseries`):
          - field 1 (`labels_refs`, packed uint32 varints): sorted unique label name/value pairs.
          - field 2 (`Sample`):
              - field 1 (`0x09`): fixed64 IEEE-754 float `value`
              - field 2 (`0x10`): int64 varint `timestamp` (ms)
              - field 3 (`0x18`): int64 varint `start_timestamp` (ms), omitted when unset (`0`)
    """
    items = list(points)
    if not items:
        raise ValueError('RW2 payload requires at least one point')
    for point in items:
        validate_rw2_point(point)

    symbols = ['']
    symbol_index = {'': 0}

    def intern(text):
        idx = symbol_index.get(text)
        if idx is not None:
            return idx
        idx = len(symbols)
        symbols.append(text)
        symbol_index[text] = idx
        return idx

    grouped = {}
    order = []
    for point in items:
        key = _canonical_labels(point['series_labels'])
        if key not in grouped:
            grouped[key] = []
            order.append(key)
        grouped[key].append(point)

    series_payloads = []
    for key in order:
        label_refs = bytearray()
        for label_k, label_v in key:
            label_refs += varint(intern(label_k))
            label_refs += varint(intern(label_v))

        ts_buf = bytearray()
        ts_buf += field(1, bytes(label_refs))
        seen_ts = set()
        for point in sorted(grouped[key], key=lambda item: item['timestamp_ms']):
            ts_ms = point['timestamp_ms']
            if ts_ms in seen_ts:
                raise ValueError(f'duplicate RW2 timestamp {ts_ms} in {_format_labels(dict(key))}')
            seen_ts.add(ts_ms)
            sample_buf = bytearray()
            sample_buf += b'\x09' + struct.pack('<d', float(point['sample_value']))
            sample_buf += b'\x10' + varint(ts_ms)
            start_ms = point['start_timestamp_ms']
            if start_ms != UNSET_START_TIMESTAMP_MS:
                sample_buf += b'\x18' + varint(start_ms)
            ts_buf += field(2, bytes(sample_buf))
        series_payloads.append(bytes(ts_buf))

    raw = bytearray()
    for sym in symbols:
        raw += field(4, sym.encode('utf-8'))
    for payload in series_payloads:
        raw += field(5, payload)
    return snappy_literal(bytes(raw))


def stage_eval_time_ms(stage_index, base_s):
    """Shifted PromQL evaluation time (ms) strictly after a stage's observations and before next."""
    return int(base_s) * 1000 + stage_index * STEP_MS + 625 + EVAL_OFFSET_MS


def stage_points(stage_index, stage_name, base_s):
    """Build 3 distinguishable RW2 scalar points for one stage using exact millisecond times.

    All sub-second offsets use exact dyadic milliseconds (multiples of 125 ms) so float seconds
    are bit-exact in IEEE 754 `f64` while keeping every observation timestamp, start_timestamp,
    and shifted evaluation timestamp pairwise distinct:
      - `shared_reset`: same series across all stages, distinct changing `start_timestamp` per stage
      - `unset_control`: same series across all stages, unset (`0`) `start_timestamp` (omitted wire)
      - `<stage_name>`: per-stage series verifying cross-tablet persistence across all rolls
    """
    stage_base_ms = int(base_s) * 1000 + stage_index * STEP_MS
    if stage_index == 0:
        shared_start_ms = stage_base_ms - 45_000 + 250
    else:
        shared_start_ms = stage_base_ms - 3_000 + ((stage_index % 6) + 2) * 125
    shared_val = (
        SHARED_RESET_VALUES[stage_index]
        if stage_index < len(SHARED_RESET_VALUES)
        else float(10 + stage_index) + 0.25
    )

    stage_start_ms = stage_base_ms - 5_000 + ((stage_index % 7) + 1) * 125

    specs = [
        (0, 'shared_reset', stage_base_ms + 125, shared_start_ms, shared_val),
        (1, 'unset_control', stage_base_ms + 375, UNSET_START_TIMESTAMP_MS,
         float(200 + stage_index * 10) + 0.5),
        (2, stage_name, stage_base_ms + 625, stage_start_ms,
         float(100 + stage_index + 1) + 0.25),
    ]
    points = []
    for slot, stream, ts_ms, start_ms, value in specs:
        labels = {
            '__name__': METRIC,
            'instance': INSTANCE_ID,
            'job': SERVICE_NAME,
            'stream': stream,
        }
        points.append({
            'stage': stage_name,
            'stage_index': stage_index,
            'slot': slot,
            'stream': stream,
            'timestamp_ms': ts_ms,
            'start_timestamp_ms': start_ms,
            'start_is_set': start_ms != UNSET_START_TIMESTAMP_MS,
            'sample_value': float(value),
            'series_labels': labels,
        })
    return points


def expected_visible_at(confirmed_points, eval_time_ms, lookback_ms=PROMQL_LOOKBACK_MS):
    """Latest confirmed sample per series visible to an instant selector at `eval_time_ms`."""
    latest = {}
    low_exclusive = eval_time_ms - lookback_ms
    for point in confirmed_points:
        ts_ms = point['timestamp_ms']
        if ts_ms > eval_time_ms:
            continue
        if ts_ms <= low_exclusive and ts_ms != eval_time_ms:
            continue
        key = _canonical_labels(point['series_labels'])
        prev = latest.get(key)
        if prev is None or ts_ms > prev['timestamp_ms']:
            latest[key] = point
    return [latest[key] for key in sorted(latest)]


def verify_rw2_write(status, headers, body, expected_samples, elapsed_s, timeout_s=TIMEOUT_S):
    """Strictly verify an RW2 write receipt: HTTP 204, empty body, no warnings, exact 3 headers."""
    if type(expected_samples) is not int or expected_samples <= 0:
        raise ValueError(f'expected_samples must be positive int, got {expected_samples!r}')
    if elapsed_s >= timeout_s or status in (408, 504):
        return 'timeout', None, [
            f'RW2 write timed out (status={status}, elapsed={elapsed_s:.3f}s)']
    norm = _normalize_headers(headers)
    if norm.get('warning'):
        return 'warning', None, [f"RW2 write returned Warning header: {norm['warning']!r}"]

    preview = body.decode(errors='replace')[:200]
    if status == 429:
        raw_receipt = {
            'samples': norm.get(RW2_SAMPLES_HEADER),
            'histograms': norm.get(RW2_HISTOGRAMS_HEADER),
            'exemplars': norm.get(RW2_EXEMPLARS_HEADER),
        }
        return 'rate_limited', raw_receipt, [
            f'RW2 write rejected with HTTP 429 (quota/pause; receipts={raw_receipt}): {preview}']
    if status in (400, 404, 405, 415, 501):
        return 'protocol_rejected', None, [
            f'RW2 write rejected by protocol/build (HTTP {status}): {preview}']
    if status != 204:
        return 'error', None, [f'RW2 write returned HTTP {status}: {preview}']
    if body:
        return 'error', None, [f'RW2 write returned non-empty HTTP 204 body: {preview}']

    required = (
        ('samples', RW2_SAMPLES_HEADER, expected_samples),
        ('histograms', RW2_HISTOGRAMS_HEADER, 0),
        ('exemplars', RW2_EXEMPLARS_HEADER, 0),
    )
    missing = []
    ambiguous = []
    parsed = {}
    for field_name, header_name, _ in required:
        raw_val = norm.get(header_name)
        if raw_val is None or not raw_val.strip():
            missing.append(header_name)
            continue
        parsed_val = _parse_nonneg_int_header(raw_val)
        if parsed_val is None:
            ambiguous.append(f'{header_name}={raw_val!r}')
            continue
        parsed[field_name] = parsed_val

    if missing:
        return 'missing_receipt', None, [
            'RW2 HTTP 204 missing required Written receipt header(s): ' + ', '.join(missing)]
    if ambiguous:
        return 'ambiguous_receipt', None, [
            'RW2 HTTP 204 returned malformed or duplicate Written receipt header(s): '
            + ', '.join(ambiguous)]

    got_triple = (parsed['samples'], parsed['histograms'], parsed['exemplars'])
    want_triple = (expected_samples, 0, 0)
    if got_triple != want_triple:
        return 'ambiguous_receipt', parsed, [
            f'RW2 Written receipt mismatch: got (samples={got_triple[0]}, '
            f'histograms={got_triple[1]}, exemplars={got_triple[2]}), '
            f'expected (samples={want_triple[0]}, histograms=0, exemplars=0)']
    return 'ok', parsed, []


def verify_export(status, headers, body, expected_points, elapsed_s, timeout_s=TIMEOUT_S):
    """Wrap rolling_exemplars.verify_export with strict Warning and HTTP 429 checks."""
    if elapsed_s >= timeout_s or status in (408, 504):
        return 'timeout', [f'export timed out (status={status}, elapsed={elapsed_s:.3f}s)']
    norm = _normalize_headers(headers)
    if norm.get('warning'):
        return 'warning', [f"export returned Warning header: {norm['warning']!r}"]
    if status == 429:
        preview = body.decode(errors='replace')[:200]
        return 'rate_limited', [f'export rejected with HTTP 429: {preview}']
    return _verify_export_body(status, body, expected_points, elapsed_s, timeout_s)


def _parse_promql_vector_envelope(op_name, status, headers, body, elapsed_s, timeout_s=TIMEOUT_S):
    if elapsed_s >= timeout_s or status in (408, 504):
        return 'timeout', None, [
            f'{op_name} timed out (status={status}, elapsed={elapsed_s:.3f}s)']
    norm = _normalize_headers(headers)
    if norm.get('warning'):
        return 'warning', None, [f"{op_name} returned Warning header: {norm['warning']!r}"]
    if status == 429:
        preview = body.decode(errors='replace')[:200]
        return 'rate_limited', None, [f'{op_name} rejected with HTTP 429: {preview}']
    try:
        doc = json.loads(body, object_pairs_hook=unique_keys)
    except (UnicodeDecodeError, ValueError) as error:
        preview = body.decode(errors='replace')[:200]
        if status in (400, 404, 405, 415, 501):
            return 'unsupported', None, [
                f'{op_name} unsupported or rejected (HTTP {status}): {preview}']
        if status != 200:
            return 'error', None, [f'{op_name} returned HTTP {status}: {preview}']
        return 'error', None, [f'{op_name} returned invalid JSON: {error}']
    if not isinstance(doc, dict):
        return 'error', None, [f'{op_name} response is not a JSON object']
    if doc.get('errorType') == 'timeout':
        return 'timeout', None, [f"{op_name} returned timeout error: {doc.get('error')}"]
    if status != 200 or doc.get('status') != 'success':
        err_type = doc.get('errorType')
        err_msg = doc.get('error')
        if status in (400, 404, 405, 415, 501) or err_type == 'bad_data':
            return 'unsupported', None, [
                f'{op_name} unsupported or rejected (status={status}, '
                f'errorType={err_type!r}, error={err_msg!r})']
        return 'error', None, [
            f'{op_name} failed (status={status}, body_status={doc.get("status")}, '
            f'error={err_msg})']
    if doc.get('error') is not None:
        return 'error', None, [f"{op_name} returned error field: {doc.get('error')!r}"]
    warnings = doc.get('warnings')
    if warnings is not None:
        if not isinstance(warnings, list):
            return 'error', None, [f'{op_name} warnings field is not a list: {warnings!r}']
        if warnings:
            return 'warning', None, [f'{op_name} returned warnings: {warnings}']
    data = doc.get('data')
    if not isinstance(data, dict):
        return 'error', None, [f'{op_name} data is not an object: {type(data).__name__}']
    if data.get('resultType') != 'vector':
        return 'error', None, [
            f"{op_name} returned resultType={data.get('resultType')!r}, expected 'vector'"]
    rows = data.get('result')
    if not isinstance(rows, list):
        return 'error', None, [f'{op_name} result is not a list: {type(rows).__name__}']
    return 'ok', rows, []


def verify_promql_seconds_vector(kind, status, headers, body, expected_points, eval_time_ms,
                                 elapsed_s, timeout_s=TIMEOUT_S):
    """Strictly verify instant vector output of `start_timestamp(...)` or `timestamp(...)`.

    Checks exact dropped-`__name__` labels, exact evaluation timestamp (`value[0]`), exact
    returned millisecond seconds string and float (`value[1]`), distinction between evaluation
    time and raw observation time, and explicit unset `start_timestamp` (`"0"`, never `t0`).
    """
    if kind not in ('start_timestamp', 'timestamp'):
        raise ValueError(f'unsupported PromQL seconds vector kind: {kind!r}')
    if not expected_points:
        return 'error', [f'no confirmed samples expected for {kind} verification']

    env_outcome, rows, env_issues = _parse_promql_vector_envelope(
        f'{kind} query', status, headers, body, elapsed_s, timeout_s)
    if env_outcome != 'ok':
        return env_outcome, env_issues

    expected_by_series = {}
    for point in expected_points:
        dropped = _dropped_name_labels(point['series_labels'])
        key = _canonical_labels(dropped)
        if key in expected_by_series:
            raise ValueError(f'duplicate expected series in {kind} check: {_format_labels(dropped)}')
        expected_by_series[key] = point

    if not rows:
        return 'missing', [
            f'{kind} query at {eval_time_ms}ms returned empty vector; '
            f'expected {len(expected_by_series)} series']

    expected_eval_s = eval_time_ms / 1000.0
    issues = []
    categories = set()
    seen_series = {}

    for idx, row in enumerate(rows):
        if not isinstance(row, dict):
            return 'error', [f'{kind} row[{idx}] is not a JSON object']
        metric, err = _parse_label_dict(row.get('metric'), f'{kind} row[{idx}] metric')
        if err:
            return 'error', [err]
        if '__name__' in metric:
            categories.add('wrong_labels')
            issues.append(f'{kind} row[{idx}] unexpectedly retained __name__: '
                          f'{_format_labels(metric)}')
            continue
        if any(bad_key in row for bad_key in ('values', 'histogram', 'histograms')):
            categories.add('error')
            issues.append(f'{kind} row {_format_labels(metric)} carried non-vector payload keys')
            continue
        raw_pair = row.get('value')
        if not isinstance(raw_pair, list) or len(raw_pair) != 2:
            categories.add('error')
            issues.append(f'{kind} row {_format_labels(metric)} missing 2-element value tuple')
            continue
        raw_eval, raw_val = raw_pair
        if not _is_number(raw_eval):
            categories.add('error')
            issues.append(f'{kind} row {_format_labels(metric)} invalid eval time: {raw_eval!r}')
            continue
        if not isinstance(raw_val, str):
            categories.add('error')
            issues.append(f'{kind} row {_format_labels(metric)} value is not a string: {raw_val!r}')
            continue
        try:
            parsed_val = float(raw_val)
        except ValueError:
            categories.add('error')
            issues.append(f'{kind} row {_format_labels(metric)} unparseable seconds: {raw_val!r}')
            continue
        if not math.isfinite(parsed_val):
            categories.add('error')
            issues.append(f'{kind} row {_format_labels(metric)} non-finite seconds: {raw_val!r}')
            continue

        key = _canonical_labels(metric)
        if key in seen_series:
            categories.add('duplicate')
            issues.append(f'{kind} returned duplicate series {_format_labels(metric)}')
            continue
        if key not in expected_by_series:
            categories.add('wrong_labels')
            issues.append(f'{kind} returned unexpected series {_format_labels(metric)}')
            continue
        seen_series[key] = metric

        point = expected_by_series[key]
        if float(raw_eval) != expected_eval_s:
            categories.add('wrong_eval_time')
            issues.append(
                f"{kind} eval time mismatch for stage {point['stage']} {_format_labels(metric)}: "
                f'got {raw_eval!r}, expected {expected_eval_s!r} ({eval_time_ms}ms)')

        obs_ms = point['timestamp_ms']
        obs_s = obs_ms / 1000.0

        if kind == 'timestamp':
            expected_str = format_wire_seconds(obs_ms)
            if float(raw_eval) == parsed_val:
                categories.add('wrong_timestamp')
                issues.append(
                    f"timestamp query for stage {point['stage']} {_format_labels(metric)} "
                    f'conflated evaluation time ({raw_eval}) with raw observation time '
                    f'({expected_str})')
            elif raw_val != expected_str or parsed_val != obs_s:
                categories.add('wrong_timestamp')
                issues.append(
                    f"timestamp mismatch for stage {point['stage']} {_format_labels(metric)}: "
                    f'got {raw_val!r}, expected {expected_str!r} ({obs_ms}ms)')
        else:
            start_ms = point['start_timestamp_ms']
            expected_str = format_wire_seconds(start_ms)
            expected_s = start_ms / 1000.0
            if start_ms == UNSET_START_TIMESTAMP_MS:
                if parsed_val == obs_s:
                    categories.add('wrong_start_timestamp')
                    issues.append(
                        f"unset start_timestamp for stage {point['stage']} "
                        f'{_format_labels(metric)} fabricated observation time t0 '
                        f'({format_wire_seconds(obs_ms)}) instead of unset "0"')
                elif raw_val != '0' or parsed_val != 0.0:
                    categories.add('wrong_start_timestamp')
                    issues.append(
                        f"unset start_timestamp mismatch for stage {point['stage']} "
                        f'{_format_labels(metric)}: got {raw_val!r}, expected unset "0"')
            else:
                if raw_val == '0' or parsed_val == 0.0:
                    categories.add('wrong_start_timestamp')
                    issues.append(
                        f"start_timestamp dropped to 0 for stage {point['stage']} "
                        f'{_format_labels(metric)}: expected {expected_str!r} ({start_ms}ms)')
                elif parsed_val == obs_s:
                    categories.add('wrong_start_timestamp')
                    issues.append(
                        f"start_timestamp for stage {point['stage']} {_format_labels(metric)} "
                        f'returned observation time ({raw_val!r}) instead of start '
                        f'{expected_str!r} ({start_ms}ms)')
                elif parsed_val == expected_eval_s:
                    categories.add('wrong_start_timestamp')
                    issues.append(
                        f"start_timestamp for stage {point['stage']} {_format_labels(metric)} "
                        f'returned evaluation time ({raw_val!r}) instead of start '
                        f'{expected_str!r} ({start_ms}ms)')
                elif raw_val != expected_str or parsed_val != expected_s:
                    categories.add('wrong_start_timestamp')
                    issues.append(
                        f"start_timestamp mismatch for stage {point['stage']} "
                        f'{_format_labels(metric)} at eval {eval_time_ms}ms: '
                        f'got {raw_val!r}, expected {expected_str!r} ({start_ms}ms)')

    for key, point in sorted(expected_by_series.items()):
        if key not in seen_series:
            categories.add('missing')
            issues.append(
                f"{kind} missing series {_format_labels(dict(key))} for stage {point['stage']} "
                f'at eval {eval_time_ms}ms')

    if not issues:
        return 'ok', []
    for priority in ('timeout', 'warning', 'rate_limited', 'unsupported', 'duplicate',
                     'wrong_labels', 'wrong_eval_time', 'wrong_start_timestamp',
                     'wrong_timestamp', 'error', 'missing'):
        if priority in categories:
            return priority, issues
    return 'error', issues


def verify_disabled_start_timestamps(status, headers, body, elapsed_s, timeout_s=TIMEOUT_S):
    """Verify `X-Prometheus-Use-Start-Timestamps: false` suppresses `start_timestamp(...)`."""
    env_outcome, rows, env_issues = _parse_promql_vector_envelope(
        'start_timestamp(disabled)', status, headers, body, elapsed_s, timeout_s)
    if env_outcome != 'ok':
        return env_outcome, env_issues
    if rows:
        return 'toggle_ignored', [
            f'start_timestamp query with {START_TS_HEADER}: false returned {len(rows)} row(s) '
            'instead of empty vector']
    return 'ok', []


class StartTimestampProbe:
    """Writes RW2 scalars with set/unset start_timestamps per stage and verifies all 3 nodes."""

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
        self.confirmed_stage_evals = []
        self.confirmed_stages = []
        self.stages = []
        self.events = []

    def _request(self, stage_name, op, node, port, method, path, body=None, headers=None,
                 eval_time_ms=None):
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
            'eval_time_ms': eval_time_ms,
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
        """Execute one stage: RW2 write via write_node, then cumulative readback on all nodes."""
        stage_issues = []
        if stage_name in self.expected_stages:
            stage_index = self.expected_stages.index(stage_name)
        else:
            stage_index = len(self.stages)
            stage_issues.append(f'unexpected stage name: {stage_name}')
        if any(row['stage'] == stage_name for row in self.stages):
            stage_issues.append(f'duplicate stage execution: {stage_name}')

        points = stage_points(stage_index, stage_name, self.base_s)
        eval_ms = stage_eval_time_ms(stage_index, self.base_s)
        payload_bytes = build_rw2_payload(points)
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
            receipt = None
            write_issues = [f'write target node {write_node} not in running ports {read_nodes}']
            write_record = {
                'node': write_node,
                'path': write_path,
                'expected_samples': len(points),
                'status': None,
                'warning': '',
                'receipt': receipt,
                'outcome': write_outcome,
                'elapsed_s': 0.0,
                'body_preview': '',
                'issues': write_issues,
            }
        else:
            status, resp_headers, reply, elapsed_s, timed_out, transport_error, event = (
                self._request(
                    stage_name, 'rw2_write', write_node, ports[write_node], 'POST', write_path,
                    body=payload_bytes, headers=dict(RW2_HEADERS)))
            if timed_out:
                write_outcome = 'timeout'
                receipt = None
                detail = transport_error or f'status={status}, elapsed={elapsed_s:.3f}s'
                write_issues = [f'RW2 write timed out on node {write_node}: {detail}']
            elif transport_error is not None:
                write_outcome = 'error'
                receipt = None
                write_issues = [f'RW2 write uncertain on node {write_node}: {transport_error}']
            else:
                write_outcome, receipt, write_issues = verify_rw2_write(
                    status, resp_headers, reply, len(points), elapsed_s, self.timeout_s)
            event['receipt'] = receipt
            event['outcome'] = write_outcome
            event['issues'] = write_issues
            self.events.append(event)
            write_record = {
                'node': write_node,
                'path': write_path,
                'expected_samples': len(points),
                'status': status,
                'warning': event['warning'],
                'receipt': receipt,
                'outcome': write_outcome,
                'elapsed_s': event['elapsed_s'],
                'body_preview': event['body_preview'],
                'issues': write_issues,
            }

        if write_record['outcome'] == 'ok':
            self.confirmed_points.extend(points)
            self.confirmed_stage_evals.append((stage_name, eval_ms))
            self.confirmed_stages.append(stage_name)
        else:
            stage_issues.extend(f'{stage_name}: {issue}' for issue in write_record['issues'])

        reads_report = []
        if read_nodes != self.nodes:
            stage_issues.append(f'{stage_name}: expected readback on nodes {self.nodes}, '
                                f'got {read_nodes}')
        if not self.confirmed_points:
            stage_issues.append(f'{stage_name}: no confirmed RW2 samples available for readback')
        else:
            export_path = self.api + '/export?' + urlencode({'match[]': METRIC})
            enable_headers = {START_TS_HEADER: 'true'}
            disable_headers = {START_TS_HEADER: 'false'}
            latest_eval_ms = self.confirmed_stage_evals[-1][1]
            disabled_path = self.api + '/query?' + urlencode({
                'query': f'start_timestamp({METRIC})',
                'time': format_wire_seconds(latest_eval_ms),
            })

            for node in read_nodes:
                port = ports[node]
                ex_status, ex_headers, ex_reply, ex_elapsed, ex_to, ex_err, ex_ev = self._request(
                    stage_name, 'export', node, port, 'GET', export_path)
                if ex_to:
                    ex_outcome = 'timeout'
                    ex_issues = [f'export timed out on node {node}: '
                                 f'{ex_err or f"status={ex_status}, elapsed={ex_elapsed:.3f}s"}']
                elif ex_err is not None:
                    ex_outcome = 'error'
                    ex_issues = [f'export transport error on node {node}: {ex_err}']
                else:
                    ex_outcome, ex_issues = verify_export(
                        ex_status, ex_headers, ex_reply, self.confirmed_points,
                        ex_elapsed, self.timeout_s)
                ex_ev['outcome'] = ex_outcome
                ex_ev['issues'] = ex_issues
                self.events.append(ex_ev)
                if ex_outcome != 'ok':
                    stage_issues.extend(
                        f'{stage_name} node {node}: {issue}' for issue in ex_issues)

                stage_checks = []
                for hist_stage, hist_eval_ms in self.confirmed_stage_evals:
                    visible = expected_visible_at(self.confirmed_points, hist_eval_ms)
                    time_param = format_wire_seconds(hist_eval_ms)
                    start_path = self.api + '/query?' + urlencode({
                        'query': f'start_timestamp({METRIC})',
                        'time': time_param,
                    })
                    ts_path = self.api + '/query?' + urlencode({
                        'query': f'timestamp({METRIC})',
                        'time': time_param,
                    })

                    st_status, st_hdrs, st_reply, st_elapsed, st_to, st_err, st_ev = self._request(
                        stage_name, 'start_timestamp', node, port, 'GET', start_path,
                        headers=enable_headers, eval_time_ms=hist_eval_ms)
                    if st_to:
                        st_outcome = 'timeout'
                        detail = st_err or f'status={st_status}, elapsed={st_elapsed:.3f}s'
                        st_issues = [f'start_timestamp query timed out on node {node}: {detail}']
                    elif st_err is not None:
                        st_outcome = 'error'
                        st_issues = [f'start_timestamp query transport error on node {node}: {st_err}']
                    else:
                        st_outcome, st_issues = verify_promql_seconds_vector(
                            'start_timestamp', st_status, st_hdrs, st_reply,
                            visible, hist_eval_ms, st_elapsed, self.timeout_s)
                    st_ev['target_stage'] = hist_stage
                    st_ev['outcome'] = st_outcome
                    st_ev['issues'] = st_issues
                    self.events.append(st_ev)

                    ts_status, ts_hdrs, ts_reply, ts_elapsed, ts_to, ts_err, ts_ev = self._request(
                        stage_name, 'timestamp', node, port, 'GET', ts_path,
                        headers=enable_headers, eval_time_ms=hist_eval_ms)
                    if ts_to:
                        ts_outcome = 'timeout'
                        detail = ts_err or f'status={ts_status}, elapsed={ts_elapsed:.3f}s'
                        ts_issues = [f'timestamp query timed out on node {node}: {detail}']
                    elif ts_err is not None:
                        ts_outcome = 'error'
                        ts_issues = [f'timestamp query transport error on node {node}: {ts_err}']
                    else:
                        ts_outcome, ts_issues = verify_promql_seconds_vector(
                            'timestamp', ts_status, ts_hdrs, ts_reply,
                            visible, hist_eval_ms, ts_elapsed, self.timeout_s)
                    ts_ev['target_stage'] = hist_stage
                    ts_ev['outcome'] = ts_outcome
                    ts_ev['issues'] = ts_issues
                    self.events.append(ts_ev)

                    if st_outcome != 'ok':
                        stage_issues.extend(
                            f'{stage_name} node {node} (at {hist_stage}): {issue}'
                            for issue in st_issues)
                    if ts_outcome != 'ok':
                        stage_issues.extend(
                            f'{stage_name} node {node} (at {hist_stage}): {issue}'
                            for issue in ts_issues)

                    stage_checks.append({
                        'target_stage': hist_stage,
                        'eval_time_ms': hist_eval_ms,
                        'expected_series': len(visible),
                        'start_timestamp': {
                            'path': start_path,
                            'status': st_status,
                            'warning': st_ev['warning'],
                            'outcome': st_outcome,
                            'elapsed_s': st_ev['elapsed_s'],
                            'issues': st_issues,
                        },
                        'timestamp': {
                            'path': ts_path,
                            'status': ts_status,
                            'warning': ts_ev['warning'],
                            'outcome': ts_outcome,
                            'elapsed_s': ts_ev['elapsed_s'],
                            'issues': ts_issues,
                        },
                    })

                dis_status, dis_hdrs, dis_reply, dis_elapsed, dis_to, dis_err, dis_ev = (
                    self._request(
                        stage_name, 'start_timestamp_disabled', node, port, 'GET', disabled_path,
                        headers=disable_headers, eval_time_ms=latest_eval_ms))
                if dis_to:
                    dis_outcome = 'timeout'
                    detail = dis_err or f'status={dis_status}, elapsed={dis_elapsed:.3f}s'
                    dis_issues = [
                        f'start_timestamp(disabled) query timed out on node {node}: {detail}']
                elif dis_err is not None:
                    dis_outcome = 'error'
                    dis_issues = [
                        f'start_timestamp(disabled) query transport error on node {node}: {dis_err}']
                else:
                    dis_outcome, dis_issues = verify_disabled_start_timestamps(
                        dis_status, dis_hdrs, dis_reply, dis_elapsed, self.timeout_s)
                dis_ev['outcome'] = dis_outcome
                dis_ev['issues'] = dis_issues
                self.events.append(dis_ev)
                if dis_outcome != 'ok':
                    stage_issues.extend(
                        f'{stage_name} node {node}: {issue}' for issue in dis_issues)

                reads_report.append({
                    'node': node,
                    'export': {
                        'path': export_path,
                        'status': ex_status,
                        'warning': ex_ev['warning'],
                        'outcome': ex_outcome,
                        'elapsed_s': ex_ev['elapsed_s'],
                        'issues': ex_issues,
                    },
                    'stage_queries': stage_checks,
                    'disabled_toggle': {
                        'path': disabled_path,
                        'eval_time_ms': latest_eval_ms,
                        'status': dis_status,
                        'warning': dis_ev['warning'],
                        'outcome': dis_outcome,
                        'elapsed_s': dis_ev['elapsed_s'],
                        'issues': dis_issues,
                    },
                })

        record = {
            'index': stage_index,
            'stage': stage_name,
            'replaced_node': replaced_node,
            'eval_time_ms': eval_ms,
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
            issues.append(f'--check-start-timestamps requires {EXPECTED_NODE_COUNT} direct nodes, '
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
                issues.append(f'unexecuted start timestamp stage: {expected}')
            elif expected not in self.confirmed_stages:
                issues.append(f'stage {expected} had no confirmed RW2 start timestamp write')
        known_positions = [self.expected_stages.index(s) for s in executed
                           if s in self.expected_stages]
        if known_positions != sorted(known_positions):
            issues.append(f'start timestamp stages ran out of order: {executed}')

        for row in self.stages:
            issues.extend(row['issues'])

        return {
            'enabled': True,
            'ingress': 'gateway' if self.gateway else 'direct',
            'encoding': ENCODING,
            'metric': METRIC,
            'unset_start_semantics': UNSET_START_SEMANTICS,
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
