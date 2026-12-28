"""Opt-in RW1 metric metadata checks across a local dual-binary rolling upgrade.

Intended ONLY for explicitly compatible Hourwing builds that both support Prometheus Remote Write
1.0 `MetricMetadata` ingestion and native `/api/v1/metadata` readback (`docs/compatibility.md`).
Compatibility is never guessed from version strings and builds are always supplied by the caller:
binary identity is recorded from SHA-256 digests, raw `--version` text, and each node's runtime
`raft.build` report. A same-binary rolling restart is rejected and cannot count as dual-binary
evidence. Only direct 3-node loopback mode is supported (`--gateway` is rejected).

Uses metadata-only Prometheus Remote Write 1.0 protobuf + Snappy framing (reusing `wire.py`, with
zero `TimeSeries` samples so sample success can never be mistaken for metadata success) across an
isolated family namespace (`rolling_upgrade_meta_*`). Before the first replacement (FROM), after
each node replacement converges, and on the settled final TO cluster, it writes distinguishable
`MetricMetadata` records (new stage family, incremental shared-family description, and
route-exclusive family) plus an explicit duplicate re-send to both the existing explicit route
(`/r/large/api/v1`) and an isolated route or default scope (`/api/v1`), then verifies every
confirmed family's exact deduplicated `(type, help, unit)` set and cross-route isolation via
native `GET .../api/v1/metadata` queries on all three nodes.
"""

import http.client
import json
import re
import socket
import time
from urllib.parse import urlencode

from rolling_exemplars import (
    expected_stage_names,
    unique_keys,
    validate_binary_pair as _validate_exemplar_pair,
    verify_stage_metadata,
)
from rolling_histograms import (
    RW1_HEADERS,
    http_call,
    verify_rw1_write,
)
from wire import field, snappy_literal, varint

ENCODING = 'rw1-metadata'
DEFAULT_API = '/api/v1'
FAMILY_PREFIX = 'rolling_upgrade_meta_'
SHARED_FAMILY = 'rolling_upgrade_meta_shared'
TIMEOUT_S = 10.0
EXPECTED_NODE_COUNT = 3
BODY_PREVIEW_LIMIT = 400
HEX_DIGITS = frozenset('0123456789abcdefABCDEF')

METRIC_TYPE_CODES = {
    'unknown': 0,
    'counter': 1,
    'gauge': 2,
    'histogram': 3,
    'gaugehistogram': 4,
    'summary': 5,
    'info': 6,
    'stateset': 7,
}
METRIC_CODE_TYPES = {code: name for name, code in METRIC_TYPE_CODES.items()}

STAGE_TYPES = ('counter', 'gauge', 'histogram', 'summary', 'info')
SHARED_TYPES = ('gauge', 'counter', 'histogram', 'summary', 'info')
EXCLUSIVE_TYPES = ('gauge', 'counter')


def _is_sha256(value):
    return isinstance(value, str) and len(value) == 64 and all(c in HEX_DIGITS for c in value)


def _normalize_headers(headers):
    if not isinstance(headers, dict):
        return {}
    return {str(k).lower(): str(v) for k, v in headers.items()}


def _record_tuple(record):
    return (record['type'], record['help'], record['unit'])


def validate_binary_pair(from_binary, to_binary, *, gateway=False):
    """Reuse rolling_exemplars binary-pair checks for direct 3-node metadata runs."""
    raw_issues = _validate_exemplar_pair(from_binary, to_binary, gateway=gateway)
    return [
        issue.replace('--check-exemplars', '--check-metadata')
             .replace('exemplar', 'metadata')
        for issue in raw_issues
    ]


def parse_route_spec(api_prefix):
    """Parse an API prefix (`/api/v1` or `/r/<route>/api/v1`) into a route descriptor."""
    if not isinstance(api_prefix, str) or not api_prefix.endswith('/api/v1'):
        raise ValueError(f'unsupported metadata API prefix: {api_prefix!r}')
    if api_prefix == DEFAULT_API:
        name = 'default'
        kind = 'default'
        slug = 'default'
    elif api_prefix.startswith('/r/'):
        route_key = api_prefix[len('/r/'):-len('/api/v1')]
        if not route_key or '/' in route_key:
            raise ValueError(f'invalid explicit metadata route prefix: {api_prefix!r}')
        slug = re.sub(r'[^a-zA-Z0-9_]+', '_', route_key).strip('_')
        if not slug:
            raise ValueError(f'route key has no identifier characters: {route_key!r}')
        name = route_key
        kind = 'explicit'
    else:
        raise ValueError(f'unsupported metadata API prefix: {api_prefix!r}')
    return {
        'name': name,
        'kind': kind,
        'slug': slug,
        'api': api_prefix,
        'exclusive_family': f'{FAMILY_PREFIX}only_{slug}',
    }


def validate_metadata_record(record):
    """Validate one RW1 MetricMetadata descriptor before wire encoding."""
    if not isinstance(record, dict):
        raise ValueError('metadata record must be a dict')
    family = record.get('family')
    if not isinstance(family, str) or not family:
        raise ValueError(f'invalid metadata family: {family!r}')
    kind = record.get('type')
    if not isinstance(kind, str) or kind not in METRIC_TYPE_CODES:
        raise ValueError(f'unsupported MetricMetadata type: {kind!r}')
    help_text = record.get('help')
    if not isinstance(help_text, str):
        raise ValueError(f'invalid metadata help: {help_text!r}')
    unit = record.get('unit')
    if not isinstance(unit, str):
        raise ValueError(f'invalid metadata unit: {unit!r}')


def encode_metric_metadata(record):
    """Encode one prompb.MetricMetadata message body (fields 1, 2, 4, 5)."""
    validate_metadata_record(record)
    out = bytearray()
    out += b'\x08' + varint(METRIC_TYPE_CODES[record['type']])
    out += field(2, record['family'].encode('utf-8'))
    if record['help']:
        out += field(4, record['help'].encode('utf-8'))
    if record['unit']:
        out += field(5, record['unit'].encode('utf-8'))
    return bytes(out)


def build_rw1_metadata_payload(records):
    """Encode metadata-only RW1 WriteRequest (field 3 repeated MetricMetadata, zero samples)."""
    items = list(records)
    if not items:
        raise ValueError('metadata RW1 payload requires at least one record')
    raw = bytearray()
    for record in items:
        raw += field(3, encode_metric_metadata(record))
    return snappy_literal(bytes(raw))


def stage_records(stage_index, stage_name, route_spec, route_index):
    """Distinguishable RW1 MetricMetadata records for one (stage, route).

    Produces:
      1. A stage-specific family shared by name across routes with route-distinct type/help/unit.
      2. A new distinct description appended to `rolling_upgrade_meta_shared` for this route so
         old and new descriptions coexist across FROM -> steps -> TO (5 <= MAX_PER_FAMILY=8).
      3. A route-exclusive family whose identical description repeats across stages to exercise
         both cross-stage deduplication and negative cross-route isolation.
    """
    stage_slug = stage_name.replace('-', '_')
    stage_family = f'{FAMILY_PREFIX}stage_{stage_slug}'
    route_name = route_spec['name']
    route_slug = route_spec['slug']
    stage_kind = STAGE_TYPES[(stage_index + route_index) % len(STAGE_TYPES)]
    shared_kind = SHARED_TYPES[(stage_index + route_index) % len(SHARED_TYPES)]
    exclusive_kind = EXCLUSIVE_TYPES[route_index % len(EXCLUSIVE_TYPES)]
    return [
        {
            'family': stage_family,
            'type': stage_kind,
            'help': f'rolling metadata {route_name} stage {stage_name} description',
            'unit': f'{route_slug}_{stage_slug}_unit',
        },
        {
            'family': SHARED_FAMILY,
            'type': shared_kind,
            'help': f'rolling metadata {route_name} shared {stage_name} rev {stage_index}',
            'unit': f'{route_slug}_shared_u{stage_index}',
        },
        {
            'family': route_spec['exclusive_family'],
            'type': exclusive_kind,
            'help': f'rolling metadata {route_name} exclusive isolation description',
            'unit': f'{route_slug}_exclusive_unit',
        },
    ]


def _parse_metadata_envelope(status, headers, body, elapsed_s, timeout_s=TIMEOUT_S):
    if elapsed_s >= timeout_s or status in (408, 504):
        return 'timeout', None, [
            f'metadata query timed out (status={status}, elapsed={elapsed_s:.3f}s)']
    norm = _normalize_headers(headers)
    if norm.get('warning'):
        return 'warning', None, [
            f"metadata query returned Warning header: {norm['warning']!r}"]
    try:
        doc = json.loads(body, object_pairs_hook=unique_keys)
    except (UnicodeDecodeError, ValueError) as error:
        if status != 200:
            preview = body.decode(errors='replace')[:200]
            return 'error', None, [f'metadata query returned HTTP {status}: {preview}']
        return 'error', None, [f'metadata query returned invalid JSON: {error}']
    if not isinstance(doc, dict):
        return 'error', None, ['metadata query response is not a JSON object']
    if doc.get('errorType') == 'timeout':
        return 'timeout', None, [f"metadata query returned timeout error: {doc.get('error')}"]
    if status != 200 or doc.get('status') != 'success':
        return 'error', None, [
            f'metadata query failed (status={status}, body_status={doc.get("status")}, '
            f'error={doc.get("error")})']
    if doc.get('error') is not None:
        return 'error', None, [f"metadata query returned error field: {doc.get('error')!r}"]
    warnings = doc.get('warnings')
    if warnings is not None:
        if not isinstance(warnings, list):
            return 'error', None, [f'metadata warnings field is not a list: {warnings!r}']
        if warnings:
            return 'warning', None, [f'metadata query returned warnings: {warnings}']
    data = doc.get('data')
    if not isinstance(data, dict):
        return 'error', None, [f'metadata data is not an object: {type(data).__name__}']
    return 'ok', data, []


def _parse_family_entries(family, raw_entries):
    if not isinstance(raw_entries, list):
        return None, [], [f'metadata family {family!r} value is not a list: '
                          f'{type(raw_entries).__name__}']
    seen = set()
    dup_issues = []
    shape_issues = []
    expected_keys = {'type', 'help', 'unit'}
    for idx, entry in enumerate(raw_entries):
        if not isinstance(entry, dict):
            shape_issues.append(f'metadata family {family!r}[{idx}] is not an object: '
                                f'{type(entry).__name__}')
            continue
        if set(entry.keys()) != expected_keys:
            shape_issues.append(f'metadata family {family!r}[{idx}] keys {sorted(entry.keys())} '
                                f'!= {sorted(expected_keys)}')
            continue
        kind = entry['type']
        help_text = entry['help']
        unit = entry['unit']
        if (not isinstance(kind, str) or not isinstance(help_text, str)
                or not isinstance(unit, str)):
            shape_issues.append(f'metadata family {family!r}[{idx}] has non-string field: '
                                f'{entry!r}')
            continue
        item = (kind, help_text, unit)
        if item in seen:
            dup_issues.append(f'metadata family {family!r} returned duplicate entry {item!r}')
            continue
        seen.add(item)
    return seen, dup_issues, shape_issues


def verify_metadata_response(
    status,
    headers,
    body,
    expected_families,
    *,
    elapsed_s,
    timeout_s=TIMEOUT_S,
    exact_keys=False,
    family_prefix=FAMILY_PREFIX,
    forbidden_families=(),
    forbidden_texts=(),
    forbidden_entries_by_family=None,
):
    """Strictly verify a native `/api/v1/metadata` response against expected route state."""
    env_outcome, data, env_issues = _parse_metadata_envelope(
        status, headers, body, elapsed_s, timeout_s)
    if env_outcome != 'ok':
        return env_outcome, env_issues

    forbidden_family_set = set(forbidden_families)
    forbidden_text_set = {t for t in forbidden_texts if t}
    forbidden_by_family = forbidden_entries_by_family or {}
    expected_sets = {family: set(entries) for family, entries in expected_families.items()}

    issues = []
    categories = set()

    for family in sorted(data):
        if family in forbidden_family_set:
            categories.add('route_leak')
            issues.append(f'metadata response leaked forbidden route family {family!r}')
            continue
        in_scope = exact_keys or (family_prefix and family.startswith(family_prefix))
        if not in_scope and family not in expected_sets:
            continue
        if family not in expected_sets:
            categories.add('extra')
            issues.append(f'metadata response returned unexpected family {family!r}')

    for family, expected_set in sorted(expected_sets.items()):
        if family not in data:
            categories.add('missing')
            issues.append(f'metadata response missing family {family!r} '
                          f'(expected {len(expected_set)} entries)')
            continue
        observed_set, dup_issues, shape_issues = _parse_family_entries(family, data[family])
        if shape_issues:
            categories.add('error')
            issues.extend(shape_issues)
            continue
        if dup_issues:
            categories.add('duplicate')
            issues.extend(dup_issues)

        other_entries = set(forbidden_by_family.get(family, ()))
        unexpected = observed_set - expected_set
        missing = expected_set - observed_set

        leaked = set()
        for entry in sorted(unexpected):
            if entry in other_entries or entry[1] in forbidden_text_set or entry[2] in forbidden_text_set:
                leaked.add(entry)
                categories.add('route_leak')
                issues.append(f'metadata family {family!r} leaked cross-route entry {entry!r}')
        non_leak_unexpected = unexpected - leaked

        if non_leak_unexpected and missing:
            categories.add('wrong_entry')
            issues.append(f'metadata family {family!r} entry mismatch: unexpected '
                          f'{sorted(non_leak_unexpected)}, missing {sorted(missing)}')
        else:
            if non_leak_unexpected:
                categories.add('extra')
                issues.append(f'metadata family {family!r} returned unexpected entries: '
                              f'{sorted(non_leak_unexpected)}')
            if missing:
                categories.add('missing')
                issues.append(f'metadata family {family!r} missing expected entries: '
                              f'{sorted(missing)}')

    if not issues:
        return 'ok', []
    for priority in ('timeout', 'warning', 'route_leak', 'duplicate', 'wrong_entry',
                     'extra', 'error', 'missing'):
        if priority in categories:
            return priority, issues
    return 'error', issues


class MetadataProbe:
    """Writes RW1 MetricMetadata per stage across two routes and verifies native readback."""

    def __init__(self, api, nodes, from_binary, to_binary, *, isolated_api=DEFAULT_API,
                 call=http_call, clock=time.monotonic_ns, timeout_s=TIMEOUT_S, gateway=False):
        primary_route = parse_route_spec(api)
        isolated_route = parse_route_spec(isolated_api)
        if primary_route['api'] == isolated_route['api']:
            raise ValueError('metadata isolation requires two distinct route API prefixes')
        if primary_route['slug'] == isolated_route['slug']:
            raise ValueError('metadata isolation requires two distinct route slugs')
        self.api = primary_route['api']
        self.isolated_api = isolated_route['api']
        self.routes = [primary_route, isolated_route]
        self.nodes = sorted(nodes)
        self.from_binary = dict(from_binary) if isinstance(from_binary, dict) else {}
        self.to_binary = dict(to_binary) if isinstance(to_binary, dict) else {}
        self.call = call
        self.clock = clock
        self.timeout_s = float(timeout_s)
        self.gateway = bool(gateway)
        self.expected_stages = expected_stage_names(self.nodes)
        self.confirmed_by_route = {route['name']: {} for route in self.routes}
        self.first_shared_by_route = {}
        self.confirmed_stages = []
        self.stages = []
        self.events = []

    def _request(self, stage_name, op, route_name, node, port, method, path,
                 body=None, headers=None):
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
            'route': route_name,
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

    def _send_rw1_write(self, stage_name, op, route_spec, write_node, ports, records):
        route_name = route_spec['name']
        write_path = route_spec['api'] + '/write'
        read_nodes = sorted(ports)
        if write_node not in ports:
            write_issues = [f'write target node {write_node} not in running ports {read_nodes}']
            return {
                'op': op,
                'route': route_name,
                'node': write_node,
                'path': write_path,
                'record_count': len(records),
                'status': None,
                'warning': '',
                'outcome': 'error',
                'elapsed_s': 0.0,
                'body_preview': '',
                'issues': write_issues,
            }
        payload_bytes = build_rw1_metadata_payload(records)
        status, resp_headers, reply, elapsed_s, timed_out, transport_error, event = self._request(
            stage_name, op, route_name, write_node, ports[write_node], 'POST', write_path,
            body=payload_bytes, headers=dict(RW1_HEADERS))
        if timed_out:
            outcome = 'timeout'
            detail = transport_error or f'status={status}, elapsed={elapsed_s:.3f}s'
            issues = [f'{op} timed out on route {route_name} node {write_node}: {detail}']
        elif transport_error is not None:
            outcome = 'error'
            issues = [f'{op} uncertain on route {route_name} node {write_node}: {transport_error}']
        else:
            outcome, issues = verify_rw1_write(
                status, resp_headers, reply, elapsed_s, self.timeout_s)
        event['outcome'] = outcome
        event['issues'] = issues
        self.events.append(event)
        return {
            'op': op,
            'route': route_name,
            'node': write_node,
            'path': write_path,
            'record_count': len(records),
            'status': status,
            'warning': event['warning'],
            'outcome': outcome,
            'elapsed_s': event['elapsed_s'],
            'body_preview': event['body_preview'],
            'issues': issues,
        }

    def _run_read_check(self, stage_name, op, route_name, node, port, path, expected_families, *,
                        exact_keys, forbidden_families, forbidden_texts,
                        forbidden_entries_by_family):
        q_status, q_headers, q_reply, q_elapsed, q_to, q_err, q_ev = self._request(
            stage_name, op, route_name, node, port, 'GET', path)
        if q_to:
            outcome = 'timeout'
            detail = q_err or f'status={q_status}, elapsed={q_elapsed:.3f}s'
            issues = [f'{op} timed out on route {route_name} node {node}: {detail}']
        elif q_err is not None:
            outcome = 'error'
            issues = [f'{op} transport error on route {route_name} node {node}: {q_err}']
        else:
            outcome, issues = verify_metadata_response(
                q_status, q_headers, q_reply, expected_families,
                elapsed_s=q_elapsed, timeout_s=self.timeout_s,
                exact_keys=exact_keys, family_prefix=FAMILY_PREFIX,
                forbidden_families=forbidden_families,
                forbidden_texts=forbidden_texts,
                forbidden_entries_by_family=forbidden_entries_by_family)
        q_ev['outcome'] = outcome
        q_ev['issues'] = issues
        self.events.append(q_ev)
        return {
            'path': path,
            'status': q_status,
            'warning': q_ev['warning'],
            'outcome': outcome,
            'elapsed_s': q_ev['elapsed_s'],
            'issues': issues,
        }

    def run_stage(self, stage_name, ports, *, write_node, replaced_node=None,
                  status_fn=None, builds_fn=None):
        """Execute one stage: RW1 metadata + duplicate writes, then native readback on all nodes."""
        stage_issues = []
        if stage_name in self.expected_stages:
            stage_index = self.expected_stages.index(stage_name)
        else:
            stage_index = len(self.stages)
            stage_issues.append(f'unexpected stage name: {stage_name}')
        if any(row['stage'] == stage_name for row in self.stages):
            stage_issues.append(f'duplicate stage execution: {stage_name}')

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

        planned_by_route = {}
        writes_report = {}
        all_writes_ok = True
        for route_index, route_spec in enumerate(self.routes):
            route_name = route_spec['name']
            records = stage_records(stage_index, stage_name, route_spec, route_index)
            planned_by_route[route_name] = records

            primary_write = self._send_rw1_write(
                stage_name, 'rw1_write', route_spec, write_node, ports, records)
            if primary_write['outcome'] == 'ok':
                route_confirmed = self.confirmed_by_route[route_name]
                for rec in records:
                    route_confirmed.setdefault(rec['family'], set()).add(_record_tuple(rec))
                    if rec['family'] == SHARED_FAMILY and route_name not in self.first_shared_by_route:
                        self.first_shared_by_route[route_name] = dict(rec)

                dup_records = list(records)
                first_shared = self.first_shared_by_route.get(route_name)
                if first_shared is not None and _record_tuple(first_shared) != _record_tuple(records[1]):
                    dup_records.append(first_shared)
                dup_write = self._send_rw1_write(
                    stage_name, 'rw1_duplicate_write', route_spec, write_node, ports, dup_records)
                if dup_write['outcome'] != 'ok':
                    all_writes_ok = False
                    stage_issues.extend(
                        f'{stage_name} route {route_name}: {issue}'
                        for issue in dup_write['issues'])
            else:
                all_writes_ok = False
                stage_issues.extend(
                    f'{stage_name} route {route_name}: {issue}'
                    for issue in primary_write['issues'])
                dup_write = {
                    'op': 'rw1_duplicate_write',
                    'route': route_name,
                    'node': write_node,
                    'path': route_spec['api'] + '/write',
                    'record_count': 0,
                    'status': None,
                    'warning': '',
                    'outcome': 'skipped',
                    'elapsed_s': 0.0,
                    'body_preview': '',
                    'issues': ['skipped duplicate write after primary metadata write failed'],
                }
            writes_report[route_name] = {
                'primary': primary_write,
                'duplicate': dup_write,
            }

        if all_writes_ok:
            self.confirmed_stages.append(stage_name)

        reads_report = []
        if read_nodes != self.nodes:
            stage_issues.append(f'{stage_name}: expected readback on nodes {self.nodes}, '
                                f'got {read_nodes}')

        for route_index, route_spec in enumerate(self.routes):
            route_name = route_spec['name']
            other_spec = self.routes[1 - route_index]
            other_name = other_spec['name']
            expected_families = self.confirmed_by_route[route_name]
            other_confirmed = self.confirmed_by_route[other_name]
            forbidden_families = {other_spec['exclusive_family']}
            forbidden_texts = set()
            for entries in other_confirmed.values():
                for _, help_text, unit in entries:
                    if help_text:
                        forbidden_texts.add(help_text)
                    if unit:
                        forbidden_texts.add(unit)
            for rec in planned_by_route.get(other_name, ()):
                if rec['help']:
                    forbidden_texts.add(rec['help'])
                if rec['unit']:
                    forbidden_texts.add(rec['unit'])

            if not expected_families:
                stage_issues.append(f'{stage_name} route {route_name}: no confirmed metadata '
                                    'available for readback')
                continue

            all_path = route_spec['api'] + '/metadata'
            shared_path = route_spec['api'] + '/metadata?' + urlencode({'metric': SHARED_FAMILY})
            isolated_path = route_spec['api'] + '/metadata?' + urlencode({
                'metric': other_spec['exclusive_family'],
            })
            expected_shared = (
                {SHARED_FAMILY: expected_families[SHARED_FAMILY]}
                if SHARED_FAMILY in expected_families else {}
            )
            other_shared = {SHARED_FAMILY: other_confirmed.get(SHARED_FAMILY, set())}

            for node in read_nodes:
                port = ports[node]
                all_res = self._run_read_check(
                    stage_name, 'metadata_all', route_name, node, port, all_path,
                    expected_families, exact_keys=False,
                    forbidden_families=forbidden_families,
                    forbidden_texts=forbidden_texts,
                    forbidden_entries_by_family=other_confirmed)
                shared_res = self._run_read_check(
                    stage_name, 'metadata_shared', route_name, node, port, shared_path,
                    expected_shared, exact_keys=True,
                    forbidden_families=forbidden_families,
                    forbidden_texts=forbidden_texts,
                    forbidden_entries_by_family=other_shared)
                iso_res = self._run_read_check(
                    stage_name, 'metadata_isolated', route_name, node, port, isolated_path,
                    {}, exact_keys=True,
                    forbidden_families=forbidden_families,
                    forbidden_texts=forbidden_texts,
                    forbidden_entries_by_family=other_confirmed)

                for check_res in (all_res, shared_res, iso_res):
                    if check_res['outcome'] != 'ok':
                        stage_issues.extend(
                            f'{stage_name} route {route_name} node {node}: {issue}'
                            for issue in check_res['issues'])

                reads_report.append({
                    'node': node,
                    'route': route_name,
                    'all': all_res,
                    'shared': shared_res,
                    'isolated': iso_res,
                })

        confirmed_counts = {
            route['name']: {
                'families': len(self.confirmed_by_route[route['name']]),
                'entries': sum(len(v) for v in self.confirmed_by_route[route['name']].values()),
                'shared_entries': len(self.confirmed_by_route[route['name']].get(SHARED_FAMILY, ())),
            }
            for route in self.routes
        }
        record = {
            'index': stage_index,
            'stage': stage_name,
            'replaced_node': replaced_node,
            'write_node': write_node,
            'read_nodes': read_nodes,
            'cluster_version': cluster_version,
            'builds': builds_report,
            'planned_records': planned_by_route,
            'confirmed_counts': confirmed_counts,
            'writes': writes_report,
            'reads': reads_report,
            'issues': stage_issues,
        }
        self.stages.append(record)
        return record

    def report(self):
        """Compile the final audit verdict across binary identity, stages, and route readbacks."""
        issues = []
        pair_issues = validate_binary_pair(self.from_binary, self.to_binary, gateway=self.gateway)
        issues.extend(pair_issues)
        if len(self.nodes) != EXPECTED_NODE_COUNT:
            issues.append(f'--check-metadata requires {EXPECTED_NODE_COUNT} direct nodes, '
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
                issues.append(f'unexecuted metadata stage: {expected}')
            elif expected not in self.confirmed_stages:
                issues.append(f'stage {expected} had no confirmed metadata writes')
        known_positions = [self.expected_stages.index(s) for s in executed
                           if s in self.expected_stages]
        if known_positions != sorted(known_positions):
            issues.append(f'metadata stages ran out of order: {executed}')

        for row in self.stages:
            issues.extend(row['issues'])

        return {
            'enabled': True,
            'ingress': 'gateway' if self.gateway else 'direct',
            'encoding': ENCODING,
            'family_prefix': FAMILY_PREFIX,
            'shared_family': SHARED_FAMILY,
            'routes': [dict(route) for route in self.routes],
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
