"""Offline regression checks for dual-binary rolling-upgrade RW2 start_timestamp verification."""

import contextlib
import importlib.util
import io
import json
import struct
import unittest
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import rolling_exemplars as exemplars
import rolling_histograms as histograms
import rolling_metadata as metadata
import rolling_starts as starts

spec = importlib.util.spec_from_file_location(
    'rolling_upgrade', Path(__file__).resolve().with_name('rolling-upgrade.py'))
probe = importlib.util.module_from_spec(spec)
spec.loader.exec_module(probe)

FROM_BIN = {
    'sha256': 'a' * 64,
    'version': 'hourwing 0.1.0 (peer protocol 1, cluster versions 1)',
}
TO_BIN = {
    'sha256': 'b' * 64,
    'version': 'hourwing 0.2.0 (peer protocol 1..=2, cluster versions 1..=2)',
}
PORTS = {1: 19001, 2: 19002, 3: 19003}
BASE_S = 1700000000


def build_report(release, peer_max=1, cluster_max=1):
    return {
        'release': release,
        'peer_protocol': {'min': 1, 'max': peer_max},
        'cluster_versions': {'min': 1, 'max': cluster_max},
    }


def _read_varint(buf, pos):
    shift = 0
    value = 0
    while True:
        byte = buf[pos]
        pos += 1
        value |= (byte & 0x7f) << shift
        if byte < 0x80:
            return value, pos
        shift += 7


def _decode_snappy_literal(compressed):
    expected_len, pos = _read_varint(compressed, 0)
    if expected_len == 0:
        return b''
    tag = compressed[pos]
    pos += 1
    assert (tag & 0x03) == 0
    code = tag >> 2
    if code < 60:
        lit_len = code + 1
    else:
        width = code - 59
        lit_len = int.from_bytes(compressed[pos:pos + width], 'little') + 1
        pos += width
    raw = compressed[pos:pos + lit_len]
    assert pos + lit_len == len(compressed) and len(raw) == expected_len
    return raw


def _iter_proto(buf):
    pos = 0
    while pos < len(buf):
        key, pos = _read_varint(buf, pos)
        fno, wire_type = key >> 3, key & 0x07
        if wire_type == 0:
            val, pos = _read_varint(buf, pos)
        elif wire_type == 1:
            val = buf[pos:pos + 8]
            pos += 8
        elif wire_type == 2:
            length, pos = _read_varint(buf, pos)
            val = buf[pos:pos + length]
            pos += length
        else:
            raise AssertionError(f'unexpected wire type {wire_type}')
        yield fno, wire_type, val


def decode_rw2_scalar_request(compressed):
    """Minimal RW2 snappy-literal + protobuf decoder verifying v2 symbol table and Sample fields."""
    raw = _decode_snappy_literal(compressed)
    symbols = []
    series_bodies = []
    for fno, wtype, val in _iter_proto(raw):
        assert fno not in (1, 2, 3), f'reserved RW2 Request field {fno}'
        if (fno, wtype) == (4, 2):
            symbols.append(val.decode('utf-8'))
        elif (fno, wtype) == (5, 2):
            series_bodies.append(val)
        else:
            raise AssertionError(f'unexpected RW2 Request field {(fno, wtype)}')
    assert symbols and symbols[0] == '', f'first RW2 symbol must be empty, got {symbols[:2]!r}'
    assert len(symbols) == len(set(symbols)), f'duplicate RW2 symbols: {symbols!r}'

    decoded_series = []
    for body in series_bodies:
        label_refs = []
        samples = []
        for fno, wtype, val in _iter_proto(body):
            if (fno, wtype) == (1, 2):
                pos = 0
                while pos < len(val):
                    idx, pos = _read_varint(val, pos)
                    label_refs.append(idx)
            elif (fno, wtype) == (2, 2):
                value = None
                timestamp_ms = None
                start_timestamp_ms = 0
                has_start_field = False
                for sfno, swtype, sval in _iter_proto(val):
                    if (sfno, swtype) == (1, 1):
                        (value,) = struct.unpack('<d', sval)
                    elif (sfno, swtype) == (2, 0):
                        timestamp_ms = sval
                    elif (sfno, swtype) == (3, 0):
                        start_timestamp_ms = sval
                        has_start_field = True
                    else:
                        raise AssertionError(f'unexpected RW2 Sample field {(sfno, swtype)}')
                samples.append({
                    'value': value,
                    'timestamp_ms': timestamp_ms,
                    'start_timestamp_ms': start_timestamp_ms,
                    'has_start_field': has_start_field,
                })
            else:
                raise AssertionError(f'unexpected RW2 TimeSeries field {(fno, wtype)}')
        assert len(label_refs) % 2 == 0 and label_refs
        labels = {}
        prev_name = None
        for i in range(0, len(label_refs), 2):
            name = symbols[label_refs[i]]
            val = symbols[label_refs[i + 1]]
            assert name and val
            if prev_name is not None:
                assert prev_name < name, f'unsorted RW2 labels: {prev_name!r} >= {name!r}'
            prev_name = name
            labels[name] = val
        assert '__name__' in labels
        decoded_series.append({'labels': labels, 'samples': samples})
    return symbols, decoded_series


def make_export_body(points):
    by_series = {}
    for point in points:
        key = tuple(sorted(point['series_labels'].items()))
        by_series.setdefault(key, []).append(point)
    lines = []
    for key, rows in sorted(by_series.items()):
        rows = sorted(rows, key=lambda item: item['timestamp_ms'])
        lines.append(json.dumps({
            'metric': dict(key),
            'timestamps': [item['timestamp_ms'] for item in rows],
            'values': [item['sample_value'] for item in rows],
        }))
    return ('\n'.join(lines) + '\n').encode('utf-8')


def make_vector_body(rows, *, warnings=None, status='success', error=None, error_type=None,
                     result_type='vector'):
    doc = {
        'status': status,
        'data': {
            'resultType': result_type,
            'result': rows,
        },
    }
    if warnings is not None:
        doc['warnings'] = warnings
    if error is not None:
        doc['error'] = error
    if error_type is not None:
        doc['errorType'] = error_type
    return json.dumps(doc).encode('utf-8')


def make_seconds_rows(points, eval_time_ms, *, field_name, keep_name=False):
    eval_s = eval_time_ms / 1000.0
    rows = []
    for point in points:
        metric = dict(point['series_labels'])
        if not keep_name:
            metric.pop('__name__', None)
        rows.append({
            'metric': metric,
            'value': [eval_s, starts.format_wire_seconds(point[field_name])],
        })
    return rows


def rw2_ok_headers(samples, histograms_written=0, exemplars_written=0):
    return {
        starts.RW2_SAMPLES_HEADER: str(samples),
        starts.RW2_HISTOGRAMS_HEADER: str(histograms_written),
        starts.RW2_EXEMPLARS_HEADER: str(exemplars_written),
    }


class CliAndDefaultPreservationTests(unittest.TestCase):
    def test_defaults_and_existing_flags_leave_start_timestamps_disabled(self):
        argv = ['old', 'new', 'work']
        for extra, gateway, reads, ex, nh, meta in [
            ([], False, False, False, False, False),
            (['--down', '10'], False, False, False, False, False),
            (['--gateway'], True, False, False, False, False),
            (['--check-reads'], False, True, False, False, False),
            (['--gateway', '--check-reads'], True, True, False, False, False),
            (['--check-exemplars'], False, False, True, False, False),
            (['--check-native-histograms'], False, False, False, True, False),
            (['--check-metadata'], False, False, False, False, True),
            (['--check-reads', '--check-exemplars', '--check-native-histograms',
              '--check-metadata'], False, True, True, True, True),
        ]:
            args = probe.parse_args(argv + extra)
            self.assertEqual(
                (args.gateway, args.check_reads, args.check_exemplars,
                 args.check_native_histograms, args.check_metadata, args.check_start_timestamps),
                (gateway, reads, ex, nh, meta, False))

    def test_check_start_timestamps_enables_explicitly_combines_and_rejects_gateway(self):
        args = probe.parse_args(['old', 'new', 'work', '--check-start-timestamps'])
        self.assertTrue(args.check_start_timestamps)
        self.assertFalse(args.gateway)
        args = probe.parse_args([
            'old', 'new', 'work', '--check-reads', '--check-exemplars',
            '--check-native-histograms', '--check-metadata', '--check-start-timestamps',
        ])
        self.assertTrue(args.check_reads)
        self.assertTrue(args.check_exemplars)
        self.assertTrue(args.check_native_histograms)
        self.assertTrue(args.check_metadata)
        self.assertTrue(args.check_start_timestamps)
        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit) as ctx:
                probe.parse_args(['old', 'new', 'work', '--gateway', '--check-start-timestamps'])
        self.assertNotEqual(ctx.exception.code, 0)

    def test_failures_helper_preserves_defaults_and_checks_start_timestamps(self):
        base = {
            'nodes': [1, 2, 3],
            'max_burst_s': 1.0,
            'steps': [
                {'index': i, 'node': n, 'exit_status': 0, 'audit': {'issues': []},
                 'departure': {'longest_burst_s': 0.0}, 'return': {'longest_burst_s': 0.1}}
                for i, n in [(1, 2), (2, 3), (3, 1)]
            ],
            'overall': {'longest_burst_s': 0.1},
            'writes': {'204': 50},
            'final': {
                'even': True,
                'placement': [[11, 11, 10], [10, 11, 11]],
                'ledger': {'verified': 50, 'unacknowledged_visible': 0},
                'pairs': probe.TABLETS,
            },
        }
        self.assertEqual(probe.failures(base), [])
        passing_starts = dict(base, start_timestamps={'passed': True, 'issues': []})
        self.assertEqual(probe.failures(passing_starts), [])
        failing_starts = dict(base, start_timestamps={
            'passed': False,
            'issues': ['unexecuted start timestamp stage: final'],
        })
        self.assertEqual(probe.failures(failing_starts),
                         ['unexecuted start timestamp stage: final'])
        tampered_starts = dict(base, start_timestamps={'passed': False, 'issues': []})
        self.assertEqual(probe.failures(tampered_starts),
                         ['start timestamp verification failed or incomplete'])


class BinaryIdentityAndWireEncodingTests(unittest.TestCase):
    def test_distinct_sha256_passes_without_version_guessing_and_rejects_same_or_gateway(self):
        same_ver_a = {'sha256': '1' * 64, 'version': 'hourwing 0.1.0'}
        same_ver_b = {'sha256': '2' * 64, 'version': 'hourwing 0.1.0'}
        self.assertEqual(starts.validate_binary_pair(same_ver_a, same_ver_b), [])
        none_a = {'sha256': '1' * 64, 'version': None}
        none_b = {'sha256': '2' * 64, 'version': None}
        self.assertEqual(starts.validate_binary_pair(none_a, none_b), [])

        same_sha_a = {'sha256': 'a' * 64, 'version': 'hourwing 0.1.0'}
        same_sha_b = {'sha256': 'A' * 64, 'version': 'hourwing 0.2.0'}
        issues = starts.validate_binary_pair(same_sha_a, same_sha_b)
        self.assertEqual(len(issues), 1)
        self.assertIn('same-binary rolling restart', issues[0])
        self.assertIn('start timestamp', issues[0])

        gw_issues = starts.validate_binary_pair({'sha256': 'short'}, {'sha256': None}, gateway=True)
        self.assertEqual(len(gw_issues), 3)
        self.assertTrue(any('--check-start-timestamps' in i and '--gateway' in i for i in gw_issues))

    def test_isolated_metric_and_rw2_wire_roundtrip_across_all_five_stages(self):
        self.assertNotIn(starts.METRIC, (probe.METRIC, exemplars.METRIC, histograms.METRIC))
        self.assertFalse(starts.METRIC.startswith(metadata.FAMILY_PREFIX))

        shared_starts = set()
        all_obs_times = set()
        all_eval_times = set()
        for idx, stage_name in enumerate(starts.expected_stage_names([1, 2, 3])):
            pts = starts.stage_points(idx, stage_name, BASE_S)
            eval_ms = starts.stage_eval_time_ms(idx, BASE_S)
            all_eval_times.add(eval_ms)
            self.assertEqual(len(pts), 3)

            wire_bytes = starts.build_rw2_payload(pts)
            symbols, decoded = decode_rw2_scalar_request(wire_bytes)
            self.assertEqual(symbols[0], '')
            self.assertEqual(len(decoded), 3)

            by_stream = {entry['labels']['stream']: entry for entry in decoded}
            for point in pts:
                stream = point['stream']
                self.assertIn(stream, by_stream)
                sample, = by_stream[stream]['samples']
                self.assertEqual(sample['timestamp_ms'], point['timestamp_ms'])
                self.assertEqual(sample['value'], point['sample_value'])
                self.assertEqual(sample['start_timestamp_ms'], point['start_timestamp_ms'])
                self.assertEqual(sample['has_start_field'], point['start_timestamp_ms'] != 0)
                self.assertLess(point['timestamp_ms'], eval_ms)
                self.assertNotIn(point['timestamp_ms'], all_obs_times)
                all_obs_times.add(point['timestamp_ms'])
                if stream == 'shared_reset':
                    self.assertGreater(point['start_timestamp_ms'], 0)
                    self.assertLess(point['start_timestamp_ms'], point['timestamp_ms'])
                    self.assertNotIn(point['start_timestamp_ms'], shared_starts)
                    shared_starts.add(point['start_timestamp_ms'])
                elif stream == 'unset_control':
                    self.assertEqual(point['start_timestamp_ms'], 0)
                    self.assertFalse(sample['has_start_field'])
                else:
                    self.assertGreater(point['start_timestamp_ms'], 0)
                    self.assertLess(point['start_timestamp_ms'], point['timestamp_ms'])

        self.assertEqual(len(shared_starts), 5)
        self.assertTrue(all_obs_times.isdisjoint(all_eval_times))
        self.assertTrue(shared_starts.isdisjoint(all_obs_times))
        self.assertTrue(shared_starts.isdisjoint(all_eval_times))

    def test_invalid_rw2_points_and_format_wire_seconds(self):
        self.assertEqual(starts.format_wire_seconds(0), '0')
        self.assertEqual(starts.format_wire_seconds(1700000000000), '1700000000')
        self.assertEqual(starts.format_wire_seconds(1700000000500), '1700000000.5')
        self.assertEqual(starts.format_wire_seconds(1700000000250), '1700000000.25')
        self.assertEqual(starts.format_wire_seconds(1700000000125), '1700000000.125')
        with self.assertRaises(ValueError):
            starts.build_rw2_payload([])
        valid = starts.stage_points(0, 'from', BASE_S)[0]
        bad_cases = [
            dict(valid, series_labels={'stream': 'no_name'}),
            dict(valid, series_labels={'__name__': starts.METRIC, 'stream': ''}),
            dict(valid, timestamp_ms=0),
            dict(valid, timestamp_ms=-1),
            dict(valid, start_timestamp_ms=-5),
            dict(valid, sample_value=float('nan')),
        ]
        for bad in bad_cases:
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    starts.build_rw2_payload([bad])


class ReceiptAndReadbackVerificationTests(unittest.TestCase):
    def setUp(self):
        self.points = starts.stage_points(0, 'from', BASE_S)
        self.eval_ms = starts.stage_eval_time_ms(0, BASE_S)

    def test_rw2_write_receipt_validation_rejects_missing_ambiguous_429_protocol_and_warnings(self):
        self.assertEqual(
            starts.verify_rw2_write(204, rw2_ok_headers(3), b'', 3, 0.05),
            ('ok', {'samples': 3, 'histograms': 0, 'exemplars': 0}, []))

        cases = [
            ('missing samples header', 204,
             {starts.RW2_HISTOGRAMS_HEADER: '0', starts.RW2_EXEMPLARS_HEADER: '0'},
             b'', 0.05, 'missing_receipt'),
            ('missing histograms header', 204,
             {starts.RW2_SAMPLES_HEADER: '3', starts.RW2_EXEMPLARS_HEADER: '0'},
             b'', 0.05, 'missing_receipt'),
            ('missing all headers', 204, {}, b'', 0.05, 'missing_receipt'),
            ('duplicate comma-joined header', 204,
             dict(rw2_ok_headers(3), **{starts.RW2_SAMPLES_HEADER: '3, 3'}),
             b'', 0.05, 'ambiguous_receipt'),
            ('non-integer header', 204,
             dict(rw2_ok_headers(3), **{starts.RW2_SAMPLES_HEADER: '3.0'}),
             b'', 0.05, 'ambiguous_receipt'),
            ('wrong samples count', 204, rw2_ok_headers(2), b'', 0.05, 'ambiguous_receipt'),
            ('nonzero histograms count', 204, rw2_ok_headers(3, 1, 0), b'', 0.05,
             'ambiguous_receipt'),
            ('nonzero exemplars count', 204, rw2_ok_headers(3, 0, 1), b'', 0.05,
             'ambiguous_receipt'),
            ('http 429 even with headers', 429, rw2_ok_headers(2), b'quota exceeded', 0.05,
             'rate_limited'),
            ('http 415 protocol rejected', 415, {}, b'unsupported proto', 0.05,
             'protocol_rejected'),
            ('http 400 protocol rejected', 400, rw2_ok_headers(0), b'bad request', 0.05,
             'protocol_rejected'),
            ('http warning header', 204, dict(rw2_ok_headers(3), warning='299 - "partial"'),
             b'', 0.05, 'warning'),
            ('non-empty 204 body', 204, rw2_ok_headers(3), b'extra', 0.05, 'error'),
            ('http 503 error', 503, {}, b'quorum unavailable', 0.05, 'error'),
            ('http 504 timeout', 504, {}, b'timeout', 0.05, 'timeout'),
            ('elapsed timeout', 204, rw2_ok_headers(3), b'', starts.TIMEOUT_S, 'timeout'),
        ]
        for label, status, headers, body, elapsed, want in cases:
            with self.subTest(label=label):
                got, _, issues = starts.verify_rw2_write(status, headers, body, 3, elapsed)
                self.assertEqual(got, want, f'{label}: {issues}')
                self.assertTrue(issues)

    def test_start_timestamp_and_timestamp_vectors_catch_all_mismatch_modes(self):
        good_start = make_vector_body(
            make_seconds_rows(self.points, self.eval_ms, field_name='start_timestamp_ms'))
        good_ts = make_vector_body(
            make_seconds_rows(self.points, self.eval_ms, field_name='timestamp_ms'))
        self.assertEqual(
            starts.verify_promql_seconds_vector(
                'start_timestamp', 200, {}, good_start, self.points, self.eval_ms, 0.05),
            ('ok', []))
        self.assertEqual(
            starts.verify_promql_seconds_vector(
                'timestamp', 200, {}, good_ts, self.points, self.eval_ms, 0.05),
            ('ok', []))
        self.assertEqual(
            starts.verify_disabled_start_timestamps(200, {}, make_vector_body([]), 0.05),
            ('ok', []))

        # Unset control fabricated from t0 (timestamp_ms) instead of "0".
        fabricated_t0_rows = make_seconds_rows(
            self.points, self.eval_ms, field_name='start_timestamp_ms')
        fabricated_t0_rows[1]['value'][1] = starts.format_wire_seconds(self.points[1]['timestamp_ms'])
        got, issues = starts.verify_promql_seconds_vector(
            'start_timestamp', 200, {}, make_vector_body(fabricated_t0_rows),
            self.points, self.eval_ms, 0.05)
        self.assertEqual(got, 'wrong_start_timestamp')
        self.assertTrue(any('fabricated observation time t0' in i for i in issues), issues)

        # Set start_timestamp dropped to 0.
        dropped_rows = make_seconds_rows(
            self.points, self.eval_ms, field_name='start_timestamp_ms')
        dropped_rows[0]['value'][1] = '0'
        got, issues = starts.verify_promql_seconds_vector(
            'start_timestamp', 200, {}, make_vector_body(dropped_rows),
            self.points, self.eval_ms, 0.05)
        self.assertEqual(got, 'wrong_start_timestamp')
        self.assertTrue(any('dropped to 0' in i for i in issues), issues)

        # Observation timestamp conflated with evaluation time.
        eval_as_obs_rows = make_seconds_rows(self.points, self.eval_ms, field_name='timestamp_ms')
        eval_as_obs_rows[0]['value'][1] = starts.format_wire_seconds(self.eval_ms)
        got, issues = starts.verify_promql_seconds_vector(
            'timestamp', 200, {}, make_vector_body(eval_as_obs_rows),
            self.points, self.eval_ms, 0.05)
        self.assertEqual(got, 'wrong_timestamp')
        self.assertTrue(any('conflated evaluation time' in i for i in issues), issues)

        # Wrong evaluation timestamp in value[0].
        wrong_eval_rows = make_seconds_rows(
            self.points, self.eval_ms + 1000, field_name='start_timestamp_ms')
        got, _ = starts.verify_promql_seconds_vector(
            'start_timestamp', 200, {}, make_vector_body(wrong_eval_rows),
            self.points, self.eval_ms, 0.05)
        self.assertEqual(got, 'wrong_eval_time')

        # Retained __name__, warnings, HTTP 429, unsupported 400, disabled toggle ignored.
        kept_name = make_vector_body(
            make_seconds_rows(self.points, self.eval_ms, field_name='start_timestamp_ms',
                              keep_name=True))
        self.assertEqual(
            starts.verify_promql_seconds_vector(
                'start_timestamp', 200, {}, kept_name, self.points, self.eval_ms, 0.05)[0],
            'wrong_labels')
        self.assertEqual(
            starts.verify_promql_seconds_vector(
                'start_timestamp', 200, {'Warning': '299 - "stale"'}, good_start,
                self.points, self.eval_ms, 0.05)[0],
            'warning')
        self.assertEqual(
            starts.verify_promql_seconds_vector(
                'start_timestamp', 200, {},
                make_vector_body(
                    make_seconds_rows(self.points, self.eval_ms, field_name='start_timestamp_ms'),
                    warnings=['partial']),
                self.points, self.eval_ms, 0.05)[0],
            'warning')
        self.assertEqual(
            starts.verify_promql_seconds_vector(
                'start_timestamp', 429, {}, b'throttled', self.points, self.eval_ms, 0.05)[0],
            'rate_limited')
        self.assertEqual(
            starts.verify_promql_seconds_vector(
                'start_timestamp', 400, {},
                json.dumps({'status': 'error', 'errorType': 'bad_data',
                            'error': 'unknown function start_timestamp'}).encode(),
                self.points, self.eval_ms, 0.05)[0],
            'unsupported')
        self.assertEqual(
            starts.verify_disabled_start_timestamps(200, {}, good_start, 0.05)[0],
            'toggle_ignored')


class ProbeLifecycleTests(unittest.TestCase):
    def _run_stages(self, *, from_bin=FROM_BIN, to_bin=TO_BIN, stages=None,
                    write_hook=None, export_hook=None, query_hook=None):
        stored = []
        calls = []
        tick = [1_000_000_000]

        def clock():
            tick[0] += 5_000_000
            return tick[0]

        def fake_call(port, method, path, body=None, headers=None, timeout=10.0):
            calls.append((port, method, path, headers or {}, timeout))
            parsed = urlsplit(path)
            norm_req_headers = {k.lower(): v for k, v in (headers or {}).items()}
            if method == 'POST' and parsed.path == probe.API + '/write':
                if write_hook is not None:
                    override = write_hook(port, path, body, headers)
                    if override is not None:
                        return override
                self.assertEqual(headers, starts.RW2_HEADERS)
                _, decoded_series = decode_rw2_scalar_request(body)
                written = 0
                for entry in decoded_series:
                    for sample in entry['samples']:
                        stored.append({
                            'series_labels': dict(entry['labels']),
                            'timestamp_ms': sample['timestamp_ms'],
                            'start_timestamp_ms': sample['start_timestamp_ms'],
                            'sample_value': sample['value'],
                        })
                        written += 1
                return 204, rw2_ok_headers(written), b''

            if method == 'GET' and parsed.path == probe.API + '/export':
                if export_hook is not None:
                    override = export_hook(port, path, stored)
                    if override is not None:
                        return override
                qs = parse_qs(parsed.query)
                self.assertEqual(qs.get('match[]'), [starts.METRIC])
                return 200, {'content-type': 'application/jsonl'}, make_export_body(stored)

            if method == 'GET' and parsed.path == probe.API + '/query':
                if query_hook is not None:
                    override = query_hook(port, path, norm_req_headers, stored)
                    if override is not None:
                        return override
                qs = parse_qs(parsed.query)
                expr = qs['query'][0]
                eval_ms = round(float(qs['time'][0]) * 1000)
                use_starts = norm_req_headers.get('x-prometheus-use-start-timestamps', 'true')
                visible = starts.expected_visible_at(stored, eval_ms)
                if expr == f'start_timestamp({starts.METRIC})':
                    if use_starts == 'false':
                        rows = []
                    else:
                        rows = make_seconds_rows(visible, eval_ms, field_name='start_timestamp_ms')
                elif expr == f'timestamp({starts.METRIC})':
                    rows = make_seconds_rows(visible, eval_ms, field_name='timestamp_ms')
                else:
                    raise AssertionError(f'unexpected PromQL query: {expr!r}')
                return 200, {'content-type': 'application/json'}, make_vector_body(rows)

            raise AssertionError(f'unexpected request: {method} {path}')

        checker = starts.StartTimestampProbe(
            probe.API, [1, 2, 3], from_bin, to_bin,
            call=fake_call, clock=clock, base_s=BASE_S, timeout_s=10.0, gateway=False)
        schedule = stages or [
            ('from', 1, None, {'1': build_report('0.1.0'), '2': build_report('0.1.0'),
                               '3': build_report('0.1.0')}),
            ('step-1', 2, 2, {'1': build_report('0.1.0'), '2': build_report('0.2.0', 2, 2),
                              '3': build_report('0.1.0')}),
            ('step-2', 1, 3, {'1': build_report('0.1.0'), '2': build_report('0.2.0', 2, 2),
                              '3': build_report('0.2.0', 2, 2)}),
            ('step-3', 1, 1, {'1': build_report('0.2.0', 2, 2), '2': build_report('0.2.0', 2, 2),
                              '3': build_report('0.2.0', 2, 2)}),
            ('final', 1, None, {'1': build_report('0.2.0', 2, 2), '2': build_report('0.2.0', 2, 2),
                                '3': build_report('0.2.0', 2, 2)}),
        ]
        for stage_name, write_node, replaced, bmap in schedule:
            checker.run_stage(
                stage_name, PORTS, write_node=write_node, replaced_node=replaced,
                status_fn=lambda: {'raft': {'cluster_version': 1}},
                builds_fn=lambda bmap=bmap: bmap)
        return checker, calls, stored

    def test_full_five_stage_dual_binary_roll_passes_with_cumulative_readback(self):
        checker, calls, stored = self._run_stages()
        report = checker.report()
        self.assertTrue(report['passed'], report['issues'])
        self.assertEqual(report['issues'], [])
        self.assertEqual(report['evidence_kind'], 'dual_binary')
        self.assertTrue(report['distinct_binaries'])
        self.assertEqual(report['unset_start_semantics'], starts.UNSET_START_SEMANTICS)
        self.assertEqual(report['expected_stages'],
                         ['from', 'step-1', 'step-2', 'step-3', 'final'])
        self.assertEqual(report['confirmed_stages'],
                         ['from', 'step-1', 'step-2', 'step-3', 'final'])
        self.assertEqual(len(stored), 15)
        # 5 writes + 3 nodes * (5 exports + (1+2+3+4+5)*2 PromQL queries + 5 disabled checks) = 125.
        self.assertEqual(len(calls), 125)
        self.assertEqual(len(checker.events), 125)
        serialized = json.dumps({'report': report, 'events': checker.events})
        for forbidden in ('http://', 'https://', 'Authorization', 'BEGIN CERTIFICATE', 'secret'):
            self.assertNotIn(forbidden, serialized)

    def test_same_binary_and_missing_stages_fail(self):
        checker, _, _ = self._run_stages(from_bin=FROM_BIN, to_bin=dict(FROM_BIN))
        report = checker.report()
        self.assertFalse(report['passed'])
        self.assertEqual(report['evidence_kind'], 'same_binary_restart')
        self.assertTrue(any('same-binary rolling restart' in i for i in report['issues']))

        partial = [
            ('from', 1, None, {'1': build_report('0.1.0'), '2': build_report('0.1.0'),
                               '3': build_report('0.1.0')}),
            ('step-1', 2, 2, {'1': build_report('0.1.0'), '2': build_report('0.2.0', 2, 2),
                              '3': build_report('0.1.0')}),
        ]
        checker, _, _ = self._run_stages(stages=partial)
        report = checker.report()
        self.assertFalse(report['passed'])
        for missing in ('step-2', 'step-3', 'final'):
            self.assertTrue(any(f'unexecuted start timestamp stage: {missing}' in i
                                for i in report['issues']), report['issues'])

    def test_only_last_sample_correct_fails_when_earlier_start_timestamp_overwritten(self):
        # Simulate a buggy node that overwrites every historical start_timestamp on shared_reset
        # with the latest sample's start_timestamp (so only the latest sample looks right).
        def overwrite_shared_history_on_node2(port, path, req_headers, stored):
            if port != PORTS[2] or req_headers.get('x-prometheus-use-start-timestamps') == 'false':
                return None
            qs = parse_qs(urlsplit(path).query)
            if qs['query'][0] != f'start_timestamp({starts.METRIC})':
                return None
            eval_ms = round(float(qs['time'][0]) * 1000)
            shared_all = [p for p in stored if p['series_labels']['stream'] == 'shared_reset']
            if len(shared_all) < 2:
                return None
            latest_start = shared_all[-1]['start_timestamp_ms']
            visible = starts.expected_visible_at(stored, eval_ms)
            corrupted = []
            for p in visible:
                copy = dict(p)
                if copy['series_labels']['stream'] == 'shared_reset':
                    copy['start_timestamp_ms'] = latest_start
                corrupted.append(copy)
            return 200, {'content-type': 'application/json'}, make_vector_body(
                make_seconds_rows(corrupted, eval_ms, field_name='start_timestamp_ms'))

        checker, _, _ = self._run_stages(query_hook=overwrite_shared_history_on_node2)
        report = checker.report()
        self.assertFalse(report['passed'])
        self.assertTrue(
            any('node 2 (at from)' in i and 'start_timestamp mismatch' in i
                for i in report['issues']),
            report['issues'])

    def test_429_missing_receipt_protocol_reject_unset_t0_and_unsupported_readback_fail(self):
        # 1. HTTP 429 on step-1 write refuses confirmation even if Written headers appear.
        write_num = [0]

        def rate_limit_step1(port, path, body, headers):
            write_num[0] += 1
            if write_num[0] == 2:
                return 429, rw2_ok_headers(1), b'cardinality quota exceeded'
            return None

        checker, _, _ = self._run_stages(write_hook=rate_limit_step1)
        report = checker.report()
        self.assertFalse(report['passed'])
        self.assertNotIn('step-1', report['confirmed_stages'])
        self.assertTrue(any('step-1' in i and '429' in i for i in report['issues']),
                        report['issues'])

        # 2. Missing Written receipt header on step-2 fails write confirmation.
        write_num2 = [0]

        def drop_receipt_step2(port, path, body, headers):
            write_num2[0] += 1
            if write_num2[0] == 3:
                return 204, {}, b''
            return None

        checker, _, _ = self._run_stages(write_hook=drop_receipt_step2)
        report = checker.report()
        self.assertFalse(report['passed'])
        self.assertNotIn('step-2', report['confirmed_stages'])
        self.assertTrue(any('step-2' in i and 'missing required Written receipt' in i
                            for i in report['issues']), report['issues'])

        # 3. Protocol rejection HTTP 415 on from fails with clear reason (never trusts sent bytes).
        def reject_rw2_from(port, path, body, headers):
            return 415, {}, b'unsupported remote write protobuf message'

        checker, _, _ = self._run_stages(write_hook=reject_rw2_from)
        report = checker.report()
        self.assertFalse(report['passed'])
        self.assertEqual(report['confirmed_stages'], [])
        self.assertTrue(any('from' in i and 'HTTP 415' in i for i in report['issues']),
                        report['issues'])
        self.assertTrue(any('no confirmed RW2 samples' in i for i in report['issues']),
                        report['issues'])

        # 4. Node 3 fabricates t0 for unset_control on step-3.
        def fabricate_t0_on_node3(port, path, req_headers, stored):
            if port != PORTS[3] or req_headers.get('x-prometheus-use-start-timestamps') == 'false':
                return None
            qs = parse_qs(urlsplit(path).query)
            if qs['query'][0] != f'start_timestamp({starts.METRIC})':
                return None
            eval_ms = round(float(qs['time'][0]) * 1000)
            visible = starts.expected_visible_at(stored, eval_ms)
            corrupted = []
            for p in visible:
                copy = dict(p)
                if copy['series_labels']['stream'] == 'unset_control':
                    copy['start_timestamp_ms'] = copy['timestamp_ms']
                corrupted.append(copy)
            return 200, {'content-type': 'application/json'}, make_vector_body(
                make_seconds_rows(corrupted, eval_ms, field_name='start_timestamp_ms'))

        checker, _, _ = self._run_stages(query_hook=fabricate_t0_on_node3)
        report = checker.report()
        self.assertFalse(report['passed'])
        self.assertTrue(any('node 3' in i and 'fabricated observation time t0' in i
                            for i in report['issues']), report['issues'])

        # 5. Build that cannot read back start_timestamp(...) reports unsupported stage & reason.
        def unsupported_start_ts_fn(port, path, req_headers, stored):
            qs = parse_qs(urlsplit(path).query)
            if qs['query'][0].startswith('start_timestamp('):
                return 400, {'content-type': 'application/json'}, json.dumps({
                    'status': 'error',
                    'errorType': 'bad_data',
                    'error': 'unknown function with name "start_timestamp"',
                }).encode('utf-8')
            return None

        checker, _, _ = self._run_stages(query_hook=unsupported_start_ts_fn)
        report = checker.report()
        self.assertFalse(report['passed'])
        self.assertTrue(any('unsupported or rejected' in i and 'unknown function' in i
                            for i in report['issues']), report['issues'])

        # 6. Export warning header fails export readback.
        def warn_export_on_node1(port, path, stored):
            if port == PORTS[1]:
                return 200, {'Warning': '299 - "partial export"'}, make_export_body(stored)
            return None

        checker, _, _ = self._run_stages(export_hook=warn_export_on_node1)
        report = checker.report()
        self.assertFalse(report['passed'])
        self.assertTrue(any('node 1' in i and 'Warning header' in i for i in report['issues']),
                        report['issues'])


if __name__ == '__main__':
    unittest.main()
