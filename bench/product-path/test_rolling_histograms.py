"""Offline regression checks for dual-binary rolling-upgrade native histogram verification."""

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


def _fmt_num(value):
    if value == int(value):
        return str(int(value))
    return str(value)


def make_matrix_body(points, *, warnings=None):
    by_series = {}
    for point in points:
        key = tuple(sorted(point['series_labels'].items()))
        by_series.setdefault(key, []).append(point)
    result = []
    for key, rows in sorted(by_series.items()):
        rows = sorted(rows, key=lambda r: r['timestamp_ms'])
        result.append({
            'metric': dict(key),
            'histograms': [
                [
                    row['timestamp_s'],
                    {
                        'count': _fmt_num(row['expected_count']),
                        'sum': _fmt_num(row['expected_sum']),
                        'buckets': [
                            [b[0], _fmt_num(b[1]), _fmt_num(b[2]), _fmt_num(b[3])]
                            for b in row['expected_buckets']
                        ],
                    },
                ]
                for row in rows
            ],
        })
    doc = {'status': 'success', 'data': {'resultType': 'matrix', 'result': result}}
    if warnings is not None:
        doc['warnings'] = warnings
    return json.dumps(doc).encode('utf-8')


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


def _decode_packed_zigzag(buf):
    pos = 0
    out = []
    while pos < len(buf):
        val, pos = _read_varint(buf, pos)
        out.append(histograms.zigzag_decode(val))
    return out


def _decode_span(buf):
    span = {'offset': 0, 'length': 0}
    for fno, wtype, val in _iter_proto(buf):
        if fno == 1 and wtype == 0:
            span['offset'] = histograms.zigzag_decode(val)
        elif fno == 2 and wtype == 0:
            span['length'] = val
        else:
            raise AssertionError(f'unexpected span field {(fno, wtype)}')
    return span


def decode_rw1_histograms(compressed):
    """Minimal RW1 snappy-literal + protobuf decoder for verifying wire encoding."""
    raw = _decode_snappy_literal(compressed)
    decoded = []
    for fno, wtype, series_bytes in _iter_proto(raw):
        assert (fno, wtype) == (1, 2)
        labels = {}
        samples = []
        for sfno, swtype, sval in _iter_proto(series_bytes):
            if (sfno, swtype) == (1, 2):
                k, v = '', ''
                for lfno, lwtype, lval in _iter_proto(sval):
                    assert lwtype == 2
                    if lfno == 1:
                        k = lval.decode('utf-8')
                    elif lfno == 2:
                        v = lval.decode('utf-8')
                labels[k] = v
            elif (sfno, swtype) == (4, 2):
                hist = {
                    'schema': 0,
                    'zero_threshold': 0.0,
                    'count': 0,
                    'zero_count': 0,
                    'sum': 0.0,
                    'reset_hint': 0,
                    'negative_spans': [],
                    'negative_deltas': [],
                    'positive_spans': [],
                    'positive_deltas': [],
                }
                ts_ms = 0
                for hfno, hwtype, hval in _iter_proto(sval):
                    if (hfno, hwtype) == (1, 0):
                        hist['count'] = hval
                    elif (hfno, hwtype) == (3, 1):
                        hist['sum'] = struct.unpack('<d', hval)[0]
                    elif (hfno, hwtype) == (4, 0):
                        hist['schema'] = histograms.zigzag_decode(hval)
                    elif (hfno, hwtype) == (5, 1):
                        hist['zero_threshold'] = struct.unpack('<d', hval)[0]
                    elif (hfno, hwtype) == (6, 0):
                        hist['zero_count'] = hval
                    elif (hfno, hwtype) == (8, 2):
                        hist['negative_spans'].append(_decode_span(hval))
                    elif (hfno, hwtype) == (9, 2):
                        hist['negative_deltas'].extend(_decode_packed_zigzag(hval))
                    elif (hfno, hwtype) == (11, 2):
                        hist['positive_spans'].append(_decode_span(hval))
                    elif (hfno, hwtype) == (12, 2):
                        hist['positive_deltas'].extend(_decode_packed_zigzag(hval))
                    elif (hfno, hwtype) == (14, 0):
                        hist['reset_hint'] = hval
                    elif (hfno, hwtype) == (15, 0):
                        ts_ms = hval
                    else:
                        raise AssertionError(f'unexpected histogram field {(hfno, hwtype)}')
                samples.append((ts_ms, hist))
            else:
                raise AssertionError(f'unexpected TimeSeries field {(sfno, swtype)}')
        decoded.append((labels, samples))
    return decoded


class CliAndDefaultPreservationTests(unittest.TestCase):
    def test_defaults_and_existing_flags_leave_native_histograms_disabled(self):
        argv = ['old', 'new', 'work']
        for extra, gateway, reads, ex in [
            ([], False, False, False),
            (['--down', '10'], False, False, False),
            (['--gateway'], True, False, False),
            (['--check-reads'], False, True, False),
            (['--gateway', '--check-reads'], True, True, False),
            (['--check-exemplars'], False, False, True),
            (['--check-reads', '--check-exemplars'], False, True, True),
        ]:
            args = probe.parse_args(argv + extra)
            self.assertEqual(
                (args.gateway, args.check_reads, args.check_exemplars,
                 args.check_native_histograms),
                (gateway, reads, ex, False))

    def test_check_native_histograms_enables_explicitly_and_rejects_gateway(self):
        args = probe.parse_args(['old', 'new', 'work', '--check-native-histograms'])
        self.assertTrue(args.check_native_histograms)
        self.assertFalse(args.gateway)
        args = probe.parse_args([
            'old', 'new', 'work', '--check-reads', '--check-exemplars',
            '--check-native-histograms',
        ])
        self.assertTrue(args.check_reads)
        self.assertTrue(args.check_exemplars)
        self.assertTrue(args.check_native_histograms)
        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit) as ctx:
                probe.parse_args(['old', 'new', 'work', '--gateway', '--check-native-histograms'])
        self.assertNotEqual(ctx.exception.code, 0)

    def test_failures_helper_preserves_defaults_and_checks_native_histograms(self):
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
        passing_nh = dict(base, native_histograms={'passed': True, 'issues': []})
        self.assertEqual(probe.failures(passing_nh), [])
        failing_nh = dict(base, native_histograms={
            'passed': False,
            'issues': ['unexecuted native histogram stage: final'],
        })
        self.assertEqual(probe.failures(failing_nh), ['unexecuted native histogram stage: final'])
        tampered_nh = dict(base, native_histograms={'passed': False, 'issues': []})
        self.assertEqual(probe.failures(tampered_nh),
                         ['native histogram verification failed or incomplete'])


class BinaryIdentityTests(unittest.TestCase):
    def test_distinct_sha256_passes_without_guessing_from_version_strings(self):
        same_a = {'sha256': '1' * 64, 'version': 'hourwing 0.1.0'}
        same_b = {'sha256': '2' * 64, 'version': 'hourwing 0.1.0'}
        self.assertEqual(histograms.validate_binary_pair(same_a, same_b), [])
        none_a = {'sha256': '1' * 64, 'version': None}
        none_b = {'sha256': '2' * 64, 'version': None}
        self.assertEqual(histograms.validate_binary_pair(none_a, none_b), [])

    def test_same_binary_restart_and_gateway_are_rejected(self):
        bin_a = {'sha256': 'a' * 64, 'version': 'hourwing 0.1.0'}
        bin_b = {'sha256': 'A' * 64, 'version': 'hourwing 0.2.0'}
        issues = histograms.validate_binary_pair(bin_a, bin_b)
        self.assertEqual(len(issues), 1)
        self.assertIn('same-binary rolling restart', issues[0])
        self.assertIn('native histogram', issues[0])
        gw_issues = histograms.validate_binary_pair({'sha256': 'short'}, {'sha256': None},
                                                    gateway=True)
        self.assertEqual(len(gw_issues), 3)
        self.assertTrue(any('--check-native-histograms' in i and '--gateway' in i
                            for i in gw_issues))


class WireEncodingAndBucketsTests(unittest.TestCase):
    def test_isolated_metric_distinct_boundaries_and_rw1_wire_roundtrip(self):
        self.assertNotEqual(histograms.METRIC, probe.METRIC)
        self.assertNotEqual(histograms.METRIC, exemplars.METRIC)
        self.assertEqual(histograms.ENCODING, 'rw1-schema0-int')

        shared_boundaries = set()
        shared_counts = set()
        shared_sums = set()
        for idx, stage in enumerate(histograms.expected_stage_names([1, 2, 3])):
            ts_s = BASE_S + idx * histograms.STEP_SECONDS
            pts = histograms.stage_points(idx, stage, ts_s)
            self.assertEqual(len(pts), 2)
            wire_bytes = histograms.build_rw1_payload(pts)
            decoded = decode_rw1_histograms(wire_bytes)
            self.assertEqual(len(decoded), 2)
            for point, (labels, samples) in zip(pts, decoded):
                self.assertEqual(labels, point['series_labels'])
                self.assertEqual(len(samples), 1)
                ts_ms, hist = samples[0]
                self.assertEqual(ts_ms, point['timestamp_ms'])
                self.assertEqual(hist, point['histogram'])
                self.assertEqual(histograms.expected_buckets(hist), point['expected_buckets'])
            shared = pts[0]
            bounds = tuple((b[0], b[1], b[2]) for b in shared['expected_buckets'])
            self.assertNotIn(bounds, shared_boundaries)
            self.assertNotIn(shared['expected_count'], shared_counts)
            self.assertNotIn(shared['expected_sum'], shared_sums)
            shared_boundaries.add(bounds)
            shared_counts.add(shared['expected_count'])
            shared_sums.add(shared['expected_sum'])

    def test_invalid_histograms_fail_validation(self):
        valid = histograms.stage_points(0, 'from', BASE_S)[0]['histogram']
        bad_cases = [
            dict(valid, schema=1),
            dict(valid, count=valid['count'] + 1),
            dict(valid, zero_threshold=2.0),
            dict(valid, positive_deltas=[1, -2, 1]),
            dict(valid, positive_deltas=[1, 2]),
        ]
        for bad in bad_cases:
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    histograms.validate_histogram(bad)


class Rw1WriteVerificationTests(unittest.TestCase):
    def test_rw1_write_confirmation_is_strict(self):
        self.assertEqual(histograms.verify_rw1_write(204, {}, b'', 0.1), ('ok', []))
        cases = [
            (204, {}, b'unexpected', 0.1, 'error'),
            (204, {'Warning': '299 - "partial"'}, b'', 0.1, 'warning'),
            (200, {}, b'', 0.1, 'error'),
            (400, {}, b'bad histogram', 0.1, 'error'),
            (429, {}, b'quota exceeded', 0.1, 'error'),
            (503, {}, b'unavailable', 0.1, 'error'),
            (504, {}, b'timeout', 0.1, 'timeout'),
            (204, {}, b'', histograms.TIMEOUT_S, 'timeout'),
        ]
        for status, headers, body, elapsed, expected in cases:
            with self.subTest(status=status, headers=headers, body=body, elapsed=elapsed):
                outcome, issues = histograms.verify_rw1_write(status, headers, body, elapsed)
                self.assertEqual(outcome, expected)
                self.assertTrue(issues)


class MatrixVerificationTests(unittest.TestCase):
    def setUp(self):
        self.points = (histograms.stage_points(0, 'from', BASE_S)
                       + histograms.stage_points(1, 'step-1', BASE_S + 10))
        self.eval_time_s = (max(p['timestamp_ms'] for p in self.points) // 1000) + 20

    def test_exact_cumulative_raw_matrix_passes(self):
        body = make_matrix_body(self.points)
        self.assertEqual(
            histograms.verify_matrix(200, {}, body, self.points, self.eval_time_s, 0.1),
            ('ok', []))

    def test_matrix_failure_modes_are_all_caught(self):
        base_doc = json.loads(make_matrix_body(self.points))

        def mutate(fn):
            doc = json.loads(json.dumps(base_doc))
            fn(doc)
            return json.dumps(doc).encode('utf-8')

        only_step1 = make_matrix_body(histograms.stage_points(1, 'step-1', BASE_S + 10))
        with_warning = make_matrix_body(self.points, warnings=['truncated'])
        bad_warning = mutate(lambda d: d.__setitem__('warnings', 'bad'))
        float_downgrade = mutate(lambda d: d['data']['result'][0].__setitem__(
            'values', [[BASE_S, '1']]))
        eval_ts_leak = mutate(lambda d: d['data']['result'][0]['histograms'][0].__setitem__(
            0, self.eval_time_s))
        dup_ts = mutate(lambda d: d['data']['result'][0]['histograms'].append(
            list(d['data']['result'][0]['histograms'][0])))
        dup_series = mutate(lambda d: d['data']['result'].append(dict(d['data']['result'][0])))
        wrong_labels = mutate(lambda d: d['data']['result'][0]['metric'].__setitem__('extra', '1'))
        extra_point = mutate(lambda d: d['data']['result'][0]['histograms'].append([
            BASE_S + 25.25,
            d['data']['result'][0]['histograms'][0][1],
        ]))
        dropped_bucket = mutate(
            lambda d: d['data']['result'][0]['histograms'][0][1]['buckets'].pop(0))
        empty_buckets = mutate(
            lambda d: d['data']['result'][0]['histograms'][0][1].__setitem__('buckets', []))
        wrong_bound = mutate(
            lambda d: d['data']['result'][0]['histograms'][0][1]['buckets'][0].__setitem__(
                2, '999'))
        wrong_kind = mutate(
            lambda d: d['data']['result'][0]['histograms'][0][1]['buckets'][0].__setitem__(0, 2))
        wrong_bcount = mutate(
            lambda d: d['data']['result'][0]['histograms'][0][1]['buckets'][0].__setitem__(
                3, '99'))
        wrong_count = mutate(
            lambda d: d['data']['result'][0]['histograms'][0][1].__setitem__('count', '999'))
        wrong_sum = mutate(
            lambda d: d['data']['result'][0]['histograms'][0][1].__setitem__('sum', '999.5'))
        nan_sum = mutate(
            lambda d: d['data']['result'][0]['histograms'][0][1].__setitem__('sum', 'NaN'))
        vector_type = mutate(lambda d: d['data'].__setitem__('resultType', 'vector'))
        out_of_order = mutate(lambda d: d['data']['result'][1]['histograms'].reverse())

        cases = [
            (200, {}, b'{"status":"success","data":{"resultType":"matrix","result":[]}}',
             0.1, 'missing'),
            (200, {}, only_step1, 0.1, 'missing'),
            (200, {}, with_warning, 0.1, 'warning'),
            (200, {'Warning': '299 - "stale"'}, make_matrix_body(self.points), 0.1, 'warning'),
            (200, {}, bad_warning, 0.1, 'error'),
            (200, {}, float_downgrade, 0.1, 'wrong_type'),
            (200, {}, eval_ts_leak, 0.1, 'wrong_timestamp'),
            (200, {}, out_of_order, 0.1, 'wrong_timestamp'),
            (200, {}, dup_ts, 0.1, 'duplicate'),
            (200, {}, dup_series, 0.1, 'duplicate'),
            (200, {}, wrong_labels, 0.1, 'wrong_labels'),
            (200, {}, extra_point, 0.1, 'extra'),
            (200, {}, dropped_bucket, 0.1, 'wrong_buckets'),
            (200, {}, empty_buckets, 0.1, 'wrong_buckets'),
            (200, {}, wrong_bound, 0.1, 'wrong_buckets'),
            (200, {}, wrong_kind, 0.1, 'wrong_buckets'),
            (200, {}, wrong_bcount, 0.1, 'wrong_buckets'),
            (200, {}, wrong_count, 0.1, 'wrong_value'),
            (200, {}, wrong_sum, 0.1, 'wrong_value'),
            (200, {}, nan_sum, 0.1, 'error'),
            (200, {}, vector_type, 0.1, 'error'),
            (200, {}, b'{"status":"error","errorType":"timeout","error":"slow"}', 0.1, 'timeout'),
            (504, {}, b'timeout', 0.1, 'timeout'),
            (200, {}, make_matrix_body(self.points), histograms.TIMEOUT_S, 'timeout'),
            (500, {}, b'{"status":"error","error":"boom"}', 0.1, 'error'),
        ]
        for status, headers, body, elapsed, expected in cases:
            with self.subTest(expected=expected, status=status):
                outcome, issues = histograms.verify_matrix(
                    status, headers, body, self.points, self.eval_time_s, elapsed)
                self.assertEqual(outcome, expected)
                self.assertTrue(issues)


class ProbeLifecycleTests(unittest.TestCase):
    def _run_stages(self, *, from_bin=FROM_BIN, to_bin=TO_BIN, stages=None,
                    write_hook=None, read_hook=None):
        stored = []
        calls = []
        tick = [1_000_000_000]

        def clock():
            tick[0] += 5_000_000
            return tick[0]

        def fake_call(port, method, path, body=None, headers=None, timeout=10.0):
            calls.append((port, method, path, headers or {}, timeout))
            parsed = urlsplit(path)
            if method == 'POST' and parsed.path == '/r/large/api/v1/write':
                if write_hook is not None:
                    override = write_hook(port, path, body, headers)
                    if override is not None:
                        return override
                self.assertEqual(headers, histograms.RW1_HEADERS)
                for labels, samples in decode_rw1_histograms(body):
                    for ts_ms, hist in samples:
                        stored.append({
                            'series_labels': labels,
                            'timestamp_ms': ts_ms,
                            'timestamp_s': ts_ms / 1000.0,
                            'expected_count': float(hist['count']),
                            'expected_sum': float(hist['sum']),
                            'expected_buckets': histograms.expected_buckets(hist),
                        })
                return 204, {}, b''
            if method == 'GET' and parsed.path == '/r/large/api/v1/query':
                if read_hook is not None:
                    override = read_hook(port, path, stored)
                    if override is not None:
                        return override
                qs = parse_qs(parsed.query)
                query = qs['query'][0]
                self.assertTrue(query.startswith(f'{histograms.METRIC}['))
                self.assertTrue(query.endswith('s]'))
                self.assertNotIn('sum(', query)
                eval_s = int(qs['time'][0])
                range_s = int(query.split('[', 1)[1][:-2])
                low_ms = (eval_s - range_s) * 1000
                high_ms = eval_s * 1000
                in_window = [p for p in stored if low_ms <= p['timestamp_ms'] <= high_ms]
                return 200, {'content-type': 'application/json'}, make_matrix_body(in_window)
            raise AssertionError(f'unexpected request: {method} {path}')

        checker = histograms.NativeHistogramProbe(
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

    def test_full_five_stage_dual_binary_roll_passes(self):
        checker, calls, _ = self._run_stages()
        report = checker.report()
        self.assertTrue(report['passed'], report['issues'])
        self.assertEqual(report['issues'], [])
        self.assertEqual(report['evidence_kind'], 'dual_binary')
        self.assertTrue(report['distinct_binaries'])
        self.assertEqual(report['expected_stages'], ['from', 'step-1', 'step-2', 'step-3', 'final'])
        self.assertEqual(report['confirmed_stages'], ['from', 'step-1', 'step-2', 'step-3', 'final'])
        self.assertEqual(report['stages'][-1]['confirmed_total'], 10)
        # 5 stages * (1 RW1 write + 3 raw matrix reads) = 20 HTTP calls.
        self.assertEqual(len(calls), 20)
        self.assertEqual(len(checker.events), 20)
        serialized = json.dumps({'report': report, 'events': checker.events})
        for forbidden in ('http://', 'https://', 'Authorization', 'BEGIN CERTIFICATE', 'secret'):
            self.assertNotIn(forbidden, serialized)

    def test_same_binary_and_missing_final_stage_both_fail(self):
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
            self.assertTrue(any(f'unexecuted native histogram stage: {missing}' in i
                                for i in report['issues']), report['issues'])

    def test_rejected_write_and_dropped_history_bucket_fail_roll(self):
        writes = [0]

        def fail_second_write(port, path, body, headers):
            writes[0] += 1
            if writes[0] == 2:
                return 503, {}, b'busy'
            return None

        checker, _, _ = self._run_stages(write_hook=fail_second_write)
        report = checker.report()
        self.assertFalse(report['passed'])
        self.assertNotIn('step-1', report['confirmed_stages'])
        self.assertTrue(any('step-1' in i for i in report['issues']), report['issues'])

        def drop_from_bucket_on_node3(port, path, stored):
            if port == PORTS[3] and len(stored) >= 4:
                tampered = []
                for idx, row in enumerate(stored):
                    if idx == 0:
                        tampered.append(dict(row, expected_buckets=row['expected_buckets'][1:]))
                    else:
                        tampered.append(row)
                return 200, {'content-type': 'application/json'}, make_matrix_body(tampered)
            return None

        checker, _, _ = self._run_stages(read_hook=drop_from_bucket_on_node3)
        report = checker.report()
        self.assertFalse(report['passed'])
        self.assertTrue(any('node 3' in i and 'bucket mismatch' in i for i in report['issues']),
                        report['issues'])


if __name__ == '__main__':
    unittest.main()
