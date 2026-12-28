"""Opt-in durable exemplar checks across a local dual-binary rolling upgrade.

Intended ONLY for explicitly compatible Hourwing builds that both implement the durable
disk-backed exemplar format (`docs/compatibility.md`). Do not mix older pre-release builds
that used the removed best-effort exemplar write RPC.

Compatibility is never guessed by parsing version strings: binary identity is recorded from
SHA-256 digests, raw `--version` text, and each node's runtime `raft.build` report. A
same-binary rolling restart is rejected and cannot count as dual-binary evidence. Only
direct 3-node loopback mode is supported (`--gateway` is rejected).

Uses a single uncompressed OTLP/JSON encoding (`Content-Type: application/json`) on an
isolated metric (`rolling.upgrade.exemplar` -> `rolling_upgrade_exemplar_total`) with
synthetic local non-sensitive identifiers and no credentials or external addresses.
"""

import http.client
import json
import math
import socket
import time
from urllib.parse import urlencode

ENCODING = 'otlp-json'
OTLP_METRIC = 'rolling.upgrade.exemplar'
METRIC = 'rolling_upgrade_exemplar_total'
SERVICE_NAME = 'rolling-exemplars'
INSTANCE_ID = 'probe-local'
TIMEOUT_S = 10.0
STEP_SECONDS = 10
EXPECTED_NODE_COUNT = 3
BODY_PREVIEW_LIMIT = 400
HEX_DIGITS = frozenset('0123456789abcdefABCDEF')


def unique_keys(pairs):
    """Reject duplicate JSON object keys when decoding HTTP replies."""
    out = {}
    for key, value in pairs:
        if key in out:
            raise ValueError(f'duplicate JSON key: {key}')
        out[key] = value
    return out


def _media_type(content_type):
    if not content_type:
        return ''
    return content_type.split(';', 1)[0].strip().lower()


def _is_sha256(value):
    return isinstance(value, str) and len(value) == 64 and all(c in HEX_DIGITS for c in value)


def _is_number(value):
    return type(value) in (int, float) and math.isfinite(value)


def _canonical_labels(labels):
    return tuple(sorted(labels.items()))


def _format_labels(labels):
    inner = ','.join(f'{k}={json.dumps(v)}' for k, v in sorted(labels.items()))
    return '{' + inner + '}'


def validate_binary_pair(from_binary, to_binary, *, gateway=False):
    """Enforce direct 3-node mode and two distinct binary digests without parsing version text."""
    issues = []
    if gateway:
        issues.append('--check-exemplars only supports direct 3-node mode and cannot be '
                      'combined with --gateway')
    from_sha = from_binary.get('sha256') if isinstance(from_binary, dict) else None
    to_sha = to_binary.get('sha256') if isinstance(to_binary, dict) else None
    if not _is_sha256(from_sha):
        issues.append('missing or invalid FROM binary sha256')
    if not _is_sha256(to_sha):
        issues.append('missing or invalid TO binary sha256')
    if _is_sha256(from_sha) and _is_sha256(to_sha) and from_sha.lower() == to_sha.lower():
        issues.append(f'same-binary rolling restart ({from_sha[:12]}) cannot count as '
                      'dual-binary exemplar evidence')
    return issues


def expected_stage_names(nodes):
    """Stages required for a full local roll: FROM, after each node replacement, and final TO."""
    return ['from', *[f'step-{i}' for i in range(1, len(nodes) + 1)], 'final']


def trace_id(stage_index, slot):
    """Synthetic 16-byte lowercase hex trace ID unique to (stage_index, slot)."""
    return f'e100112233445566778899aa{stage_index:04x}{slot:04x}'


def span_id(stage_index, slot):
    """Synthetic 8-byte lowercase hex span ID unique to (stage_index, slot)."""
    return f'e1bbcc{stage_index:04x}{slot:04x}ee'


def _ns(seconds):
    return str(seconds * 1_000_000_000)


def _attr(key, value):
    if isinstance(value, bool):
        return {'key': key, 'value': {'boolValue': value}}
    if isinstance(value, int):
        return {'key': key, 'value': {'intValue': str(value)}}
    if isinstance(value, float):
        return {'key': key, 'value': {'doubleValue': value}}
    return {'key': key, 'value': {'stringValue': value}}


def stage_points(stage_index, stage_name, timestamp_s):
    """Distinguishable confirmed points for one stage: one shared series + one stage series.

    The shared stream exercises cross-version appends onto the same series across FROM -> TO,
    while the stage stream verifies distinct per-stage series labels across tablets.
    """
    specs = [
        (0, 'shared', (stage_index + 1) * 10, 1.25 + stage_index),
        (1, stage_name, 100 + stage_index + 1, 10.25 + stage_index),
    ]
    points = []
    for slot, stream, sample_int, exemplar_val in specs:
        tid = trace_id(stage_index, slot)
        sid = span_id(stage_index, slot)
        series_labels = {
            '__name__': METRIC,
            'instance': INSTANCE_ID,
            'job': SERVICE_NAME,
            'stream': stream,
        }
        exemplar_labels = {
            'span_id': sid,
            'stage': stage_name,
            'stream': stream,
            'trace_id': tid,
        }
        points.append({
            'stage': stage_name,
            'stage_index': stage_index,
            'slot': slot,
            'stream': stream,
            'timestamp_s': timestamp_s,
            'timestamp_ms': timestamp_s * 1000,
            'sample_int': sample_int,
            'sample_value': float(sample_int),
            'exemplar_value': exemplar_val,
            'trace_id': tid,
            'span_id': sid,
            'series_labels': series_labels,
            'exemplar_labels': exemplar_labels,
        })
    return points


def build_otlp_payload(points):
    """Encode stage points as a single uncompressed OTLP/JSON ExportMetricsServiceRequest."""
    data_points = []
    for point in points:
        ts = point['timestamp_s']
        data_points.append({
            'timeUnixNano': _ns(ts),
            'startTimeUnixNano': _ns(ts - 60),
            'attributes': [_attr('stream', point['stream'])],
            'asInt': str(point['sample_int']),
            'exemplars': [{
                'timeUnixNano': _ns(ts),
                'asDouble': point['exemplar_value'],
                'traceId': point['trace_id'],
                'spanId': point['span_id'],
                'filteredAttributes': [
                    _attr('stage', point['stage']),
                    _attr('stream', point['stream']),
                ],
            }],
        })
    return {
        'resourceMetrics': [{
            'resource': {
                'attributes': [
                    _attr('service.name', SERVICE_NAME),
                    _attr('service.instance.id', INSTANCE_ID),
                ],
            },
            'scopeMetrics': [{
                'scope': {'name': SERVICE_NAME, 'version': '1'},
                'metrics': [{
                    'name': OTLP_METRIC,
                    'unit': '{sample}',
                    'sum': {
                        'aggregationTemporality': 2,
                        'isMonotonic': True,
                        'dataPoints': data_points,
                    },
                }],
            }],
        }],
    }


def http_call(port, method, path, body=None, headers=None, timeout=TIMEOUT_S):
    """Single loopback HTTP request returning (status, content_type, body_bytes)."""
    conn = http.client.HTTPConnection('127.0.0.1', port, timeout=timeout)
    try:
        conn.request(method, path, body, headers or {})
        reply = conn.getresponse()
        return reply.status, reply.getheader('Content-Type') or '', reply.read()
    finally:
        conn.close()


def verify_otlp_write(status, content_type, body, elapsed_s, timeout_s=TIMEOUT_S):
    """Strictly verify an OTLP/JSON write receipt. Any uncertainty or partialSuccess fails."""
    if elapsed_s >= timeout_s or status in (408, 504):
        return 'timeout', None, [f'OTLP write timed out (status={status}, elapsed={elapsed_s:.3f}s)']
    if status != 200:
        preview = body.decode(errors='replace')[:200]
        return 'error', None, [f'OTLP write returned HTTP {status}: {preview}']
    media = _media_type(content_type)
    if media != 'application/json':
        return 'error', None, [f'OTLP write returned unexpected Content-Type {content_type!r}']
    try:
        doc = json.loads(body, object_pairs_hook=unique_keys)
    except (UnicodeDecodeError, ValueError) as error:
        return 'error', None, [f'OTLP write returned invalid JSON: {error}']
    if not isinstance(doc, dict):
        return 'error', None, [f'OTLP write returned non-object JSON: {type(doc).__name__}']
    for key in ('partialSuccess', 'partial_success'):
        if key in doc:
            partial = doc[key]
            return 'partial_success', partial, [f'OTLP write reported {key}: {partial}']
    if doc:
        return 'error', None, [f'OTLP write returned unexpected fields: {sorted(doc)}']
    return 'ok', None, []


def _parse_label_dict(raw, field_name):
    if not isinstance(raw, dict):
        return None, f'{field_name} is not an object'
    for k, v in raw.items():
        if not isinstance(k, str) or not isinstance(v, str):
            return None, f'{field_name} has non-string entry'
    return raw, None


def verify_export(status, body, expected_points, elapsed_s, timeout_s=TIMEOUT_S):
    """Verify every confirmed raw sample's labels, millisecond timestamp, and value via /export."""
    if not expected_points:
        return 'error', ['no confirmed samples expected for export verification']
    if elapsed_s >= timeout_s or status in (408, 504):
        return 'timeout', [f'export timed out (status={status}, elapsed={elapsed_s:.3f}s)']
    if status != 200:
        preview = body.decode(errors='replace')[:200]
        return 'error', [f'export returned HTTP {status}: {preview}']

    expected_by_series = {}
    for point in expected_points:
        key = _canonical_labels(point['series_labels'])
        expected_by_series.setdefault(key, {})[point['timestamp_ms']] = point

    lines = [line for line in body.splitlines() if line.strip()]
    if not lines:
        return 'missing', [f'export returned no series; expected {len(expected_by_series)}']

    issues = []
    categories = set()
    seen_series = {}
    for line in lines:
        try:
            row = json.loads(line, object_pairs_hook=unique_keys)
        except (UnicodeDecodeError, ValueError) as error:
            return 'error', [f'export returned invalid JSON line: {error}']
        if not isinstance(row, dict):
            return 'error', ['export line is not a JSON object']
        labels, err = _parse_label_dict(row.get('metric'), 'metric')
        if err:
            return 'error', [f'export {err}']
        timestamps = row.get('timestamps')
        values = row.get('values')
        if (not isinstance(timestamps, list) or not isinstance(values, list)
                or len(timestamps) != len(values)):
            return 'error', ['export has invalid or mismatched timestamps/values']
        key = _canonical_labels(labels)
        if key in seen_series:
            categories.add('duplicate')
            issues.append(f'export returned duplicate series {_format_labels(labels)}')
            continue
        if key not in expected_by_series:
            categories.add('wrong_labels')
            issues.append(f'export returned unexpected series {_format_labels(labels)}')
            continue
        seen_series[key] = labels

        expected_series = expected_by_series[key]
        observed = {}
        for ts_ms, val in zip(timestamps, values):
            if type(ts_ms) is not int:
                return 'error', [f'export timestamp is not int: {ts_ms!r}']
            if not _is_number(val):
                return 'error', [f'export value is not finite number: {val!r}']
            if ts_ms in observed:
                categories.add('duplicate')
                issues.append(f'export duplicate timestamp {ts_ms} for {_format_labels(labels)}')
                continue
            observed[ts_ms] = float(val)

        for ts_ms, point in sorted(expected_series.items()):
            if ts_ms not in observed:
                categories.add('missing')
                issues.append(f"export missing raw sample for stage {point['stage']} "
                              f"{_format_labels(labels)} at {ts_ms}")
            elif observed[ts_ms] != point['sample_value']:
                categories.add('wrong_value')
                issues.append(f"export wrong value for stage {point['stage']} "
                              f"{_format_labels(labels)} at {ts_ms}: "
                              f"got {observed[ts_ms]}, expected {point['sample_value']}")
        for ts_ms in sorted(observed):
            if ts_ms not in expected_series:
                categories.add('wrong_timestamp')
                issues.append(f'export unexpected timestamp {ts_ms} for {_format_labels(labels)}')

    for key, expected_series in sorted(expected_by_series.items()):
        if key not in seen_series:
            stages = ', '.join(sorted({p['stage'] for p in expected_series.values()}))
            categories.add('missing')
            issues.append(f'export missing series {_format_labels(dict(key))} '
                          f'(stages: {stages})')

    if not issues:
        return 'ok', []
    for priority in ('duplicate', 'wrong_labels', 'wrong_timestamp', 'wrong_value', 'missing'):
        if priority in categories:
            return priority, issues
    return 'error', issues


def verify_exemplars(status, body, expected_points, elapsed_s, timeout_s=TIMEOUT_S):
    """Verify /api/v1/query_exemplars strictly against every confirmed exemplar."""
    if not expected_points:
        return 'error', ['no confirmed exemplars expected for exemplar verification']
    if elapsed_s >= timeout_s or status in (408, 504):
        return 'timeout', [f'query_exemplars timed out (status={status}, elapsed={elapsed_s:.3f}s)']
    try:
        doc = json.loads(body, object_pairs_hook=unique_keys)
    except (UnicodeDecodeError, ValueError) as error:
        if status != 200:
            preview = body.decode(errors='replace')[:200]
            return 'error', [f'query_exemplars returned HTTP {status}: {preview}']
        return 'error', [f'query_exemplars returned invalid JSON: {error}']
    if not isinstance(doc, dict):
        return 'error', ['query_exemplars response is not a JSON object']
    if doc.get('errorType') == 'timeout':
        return 'timeout', [f"query_exemplars returned timeout error: {doc.get('error')}"]
    if status != 200 or doc.get('status') != 'success':
        return 'error', [f'query_exemplars failed (status={status}, body_status={doc.get("status")})']

    warnings = doc.get('warnings')
    if warnings is not None:
        if not isinstance(warnings, list):
            return 'error', [f'query_exemplars warnings field is not a list: {warnings!r}']
        if warnings:
            return 'warning', [f'query_exemplars returned warnings: {warnings}']

    data = doc.get('data')
    if not isinstance(data, list):
        return 'error', [f'query_exemplars data is not a list: {type(data).__name__}']

    expected_by_series = {}
    for point in expected_points:
        key = _canonical_labels(point['series_labels'])
        expected_by_series.setdefault(key, {})[point['timestamp_s']] = point

    if not data:
        return 'missing', [f'query_exemplars returned empty data; expected {len(expected_by_series)} series']

    issues = []
    categories = set()
    seen_series = {}
    for entry in data:
        if not isinstance(entry, dict):
            return 'error', ['query_exemplars data entry is not an object']
        series_labels, err = _parse_label_dict(entry.get('seriesLabels'), 'seriesLabels')
        if err:
            return 'error', [f'query_exemplars {err}']
        items = entry.get('exemplars')
        if not isinstance(items, list):
            return 'error', ['query_exemplars exemplars field is not a list']

        key = _canonical_labels(series_labels)
        if key in seen_series:
            categories.add('duplicate')
            issues.append(f'query_exemplars duplicate series {_format_labels(series_labels)}')
            continue
        if key not in expected_by_series:
            categories.add('wrong_labels')
            issues.append(f'query_exemplars unexpected series {_format_labels(series_labels)}')
            continue
        seen_series[key] = series_labels

        expected_series = expected_by_series[key]
        observed = {}
        for item in items:
            if not isinstance(item, dict):
                return 'error', ['query_exemplars exemplar entry is not an object']
            ex_labels, err = _parse_label_dict(item.get('labels'), 'exemplar labels')
            if err:
                return 'error', [f'query_exemplars {err}']
            ts = item.get('timestamp')
            if not _is_number(ts):
                return 'error', [f'query_exemplars invalid timestamp: {ts!r}']
            raw_val = item.get('value')
            if not isinstance(raw_val, str):
                return 'error', [f'query_exemplars value is not a string: {raw_val!r}']
            try:
                val = float(raw_val)
            except ValueError:
                return 'error', [f'query_exemplars unparseable value: {raw_val!r}']
            if not math.isfinite(val):
                return 'error', [f'query_exemplars non-finite value: {raw_val!r}']
            if ts in observed:
                categories.add('duplicate')
                issues.append(f'query_exemplars duplicate exemplar at timestamp {ts} '
                              f'for {_format_labels(series_labels)}')
                continue
            observed[ts] = (ex_labels, val)

        for ts_s, point in sorted(expected_series.items()):
            if ts_s not in observed:
                categories.add('missing')
                issues.append(f"query_exemplars missing exemplar for stage {point['stage']} "
                              f"{_format_labels(series_labels)} at {ts_s}")
                continue
            ex_labels, val = observed[ts_s]
            got_trace = ex_labels.get('trace_id')
            got_span = ex_labels.get('span_id')
            if got_trace != point['trace_id'] or got_span != point['span_id']:
                categories.add('wrong_id')
                issues.append(f"query_exemplars wrong trace/span id for stage {point['stage']} "
                              f"{_format_labels(series_labels)} at {ts_s}: "
                              f"got ({got_trace}, {got_span}), "
                              f"expected ({point['trace_id']}, {point['span_id']})")
            if ex_labels != point['exemplar_labels']:
                categories.add('wrong_labels')
                issues.append(f"query_exemplars wrong exemplar labels for stage {point['stage']} "
                              f"{_format_labels(series_labels)} at {ts_s}: "
                              f"got {ex_labels}, expected {point['exemplar_labels']}")
            if val != point['exemplar_value']:
                categories.add('wrong_value')
                issues.append(f"query_exemplars wrong exemplar value for stage {point['stage']} "
                              f"{_format_labels(series_labels)} at {ts_s}: "
                              f"got {val}, expected {point['exemplar_value']}")

        for ts in sorted(observed):
            if ts not in expected_series:
                categories.add('wrong_timestamp')
                issues.append(f'query_exemplars unexpected timestamp {ts} '
                              f'for {_format_labels(series_labels)}')

    for key, expected_series in sorted(expected_by_series.items()):
        if key not in seen_series:
            stages = ', '.join(sorted({p['stage'] for p in expected_series.values()}))
            categories.add('missing')
            issues.append(f'query_exemplars missing series {_format_labels(dict(key))} '
                          f'(stages: {stages})')

    if not issues:
        return 'ok', []
    for priority in ('duplicate', 'wrong_id', 'wrong_labels', 'wrong_timestamp',
                     'wrong_value', 'missing'):
        if priority in categories:
            return priority, issues
    return 'error', issues


def verify_stage_metadata(builds, nodes, cluster_version):
    """Ensure every node reported structured build identity and an integer cluster version."""
    issues = []
    if type(cluster_version) is not int or cluster_version < 1:
        issues.append(f'invalid or missing cluster_version: {cluster_version!r}')
    if not isinstance(builds, dict):
        issues.append(f'missing builds report: {builds!r}')
        return issues
    for node in nodes:
        entry = builds.get(str(node))
        if not isinstance(entry, dict):
            issues.append(f'node {node} build identity unavailable: {entry!r}')
            continue
        if 'peer_protocol' not in entry or 'cluster_versions' not in entry:
            issues.append(f'node {node} build identity missing protocol/cluster version ranges')
    return issues


class ExemplarProbe:
    """Writes distinguishable OTLP/JSON exemplar samples per stage and checks cumulative readback."""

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
        status, content_type, reply = None, '', b''
        transport_error = None
        timed_out = False
        try:
            status, content_type, reply = self.call(port, method, path, body, headers,
                                                    timeout=self.timeout_s)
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
            'content_type': content_type,
            'transport_error': transport_error,
            'body_preview': reply.decode(errors='replace')[:BODY_PREVIEW_LIMIT],
        }
        return status, content_type, reply, elapsed_s, timed_out, transport_error, event

    def run_stage(self, stage_name, ports, *, write_node, replaced_node=None,
                  status_fn=None, builds_fn=None):
        """Execute one stage: write via write_node, then read raw + exemplars from every node."""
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
        payload_bytes = json.dumps(build_otlp_payload(points)).encode('utf-8')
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

        write_path = self.api + '/otlp/v1/metrics'
        if write_node not in ports:
            write_outcome = 'error'
            partial_success = None
            write_issues = [f'write target node {write_node} not in running ports {read_nodes}']
            write_record = {
                'node': write_node,
                'path': write_path,
                'status': None,
                'content_type': '',
                'outcome': write_outcome,
                'partial_success': partial_success,
                'elapsed_s': 0.0,
                'body_preview': '',
                'issues': write_issues,
            }
        else:
            status, content_type, reply, elapsed_s, timed_out, transport_error, event = (
                self._request(
                    stage_name, 'otlp_write', write_node, ports[write_node], 'POST', write_path,
                    body=payload_bytes, headers={'Content-Type': 'application/json'}))
            if timed_out:
                write_outcome = 'timeout'
                partial_success = None
                detail = transport_error or f'status={status}, elapsed={elapsed_s:.3f}s'
                write_issues = [f'OTLP write timed out on node {write_node}: {detail}']
            elif transport_error is not None:
                write_outcome = 'error'
                partial_success = None
                write_issues = [f'OTLP write uncertain on node {write_node}: {transport_error}']
            else:
                write_outcome, partial_success, write_issues = verify_otlp_write(
                    status, content_type, reply, elapsed_s, self.timeout_s)
            event['outcome'] = write_outcome
            event['issues'] = write_issues
            self.events.append(event)
            write_record = {
                'node': write_node,
                'path': write_path,
                'status': status,
                'content_type': content_type,
                'outcome': write_outcome,
                'partial_success': partial_success,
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
        if read_nodes != self.nodes:
            stage_issues.append(f'{stage_name}: expected readback on nodes {self.nodes}, '
                                f'got {read_nodes}')
        if not self.confirmed_points:
            stage_issues.append(f'{stage_name}: no confirmed samples available for readback')
        else:
            timestamps = [p['timestamp_s'] for p in self.confirmed_points]
            export_path = self.api + '/export?' + urlencode({'match[]': METRIC})
            exemplar_path = self.api + '/query_exemplars?' + urlencode({
                'query': METRIC,
                'start': min(timestamps) - 1,
                'end': max(timestamps) + 1,
            })
            for node in read_nodes:
                port = ports[node]
                ex_status, _, ex_reply, ex_elapsed, ex_to, ex_err, ex_ev = self._request(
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
                        ex_status, ex_reply, self.confirmed_points, ex_elapsed, self.timeout_s)
                ex_ev['outcome'] = ex_outcome
                ex_ev['issues'] = ex_issues
                self.events.append(ex_ev)

                q_status, _, q_reply, q_elapsed, q_to, q_err, q_ev = self._request(
                    stage_name, 'query_exemplars', node, port, 'GET', exemplar_path)
                if q_to:
                    q_outcome = 'timeout'
                    q_issues = [f'query_exemplars timed out on node {node}: '
                                f'{q_err or f"status={q_status}, elapsed={q_elapsed:.3f}s"}']
                elif q_err is not None:
                    q_outcome = 'error'
                    q_issues = [f'query_exemplars transport error on node {node}: {q_err}']
                else:
                    q_outcome, q_issues = verify_exemplars(
                        q_status, q_reply, self.confirmed_points, q_elapsed, self.timeout_s)
                q_ev['outcome'] = q_outcome
                q_ev['issues'] = q_issues
                self.events.append(q_ev)

                if ex_outcome != 'ok':
                    stage_issues.extend(f'{stage_name} node {node}: {issue}' for issue in ex_issues)
                if q_outcome != 'ok':
                    stage_issues.extend(f'{stage_name} node {node}: {issue}' for issue in q_issues)
                reads_report.append({
                    'node': node,
                    'export': {
                        'path': export_path,
                        'status': ex_status,
                        'outcome': ex_outcome,
                        'elapsed_s': ex_ev['elapsed_s'],
                        'issues': ex_issues,
                    },
                    'exemplars': {
                        'path': exemplar_path,
                        'status': q_status,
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
            issues.append(f'--check-exemplars requires {EXPECTED_NODE_COUNT} direct nodes, '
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
                issues.append(f'unexecuted exemplar stage: {expected}')
            elif expected not in self.confirmed_stages:
                issues.append(f'stage {expected} had no confirmed exemplar write')
        known_positions = [self.expected_stages.index(s) for s in executed
                           if s in self.expected_stages]
        if known_positions != sorted(known_positions):
            issues.append(f'exemplar stages ran out of order: {executed}')

        for row in self.stages:
            issues.extend(row['issues'])

        return {
            'enabled': True,
            'ingress': 'gateway' if self.gateway else 'direct',
            'encoding': ENCODING,
            'metric': METRIC,
            'otlp_metric': OTLP_METRIC,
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
