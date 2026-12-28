"""Offline regression checks for dual-binary rolling-upgrade exemplar verification."""

import contextlib
import importlib.util
import io
import json
import unittest
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import rolling_exemplars as exemplars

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


def make_export_body(points):
    by_series = {}
    for point in points:
        key = tuple(sorted(point['series_labels'].items()))
        by_series.setdefault(key, []).append(point)
    lines = []
    for key, rows in sorted(by_series.items()):
        rows = sorted(rows, key=lambda r: r['timestamp_ms'])
        lines.append(json.dumps({
            'metric': dict(key),
            'timestamps': [r['timestamp_ms'] for r in rows],
            'values': [r['sample_int'] for r in rows],
        }))
    return ('\n'.join(lines) + '\n').encode('utf-8')


def make_exemplars_body(points, *, warnings=None):
    by_series = {}
    for point in points:
        key = tuple(sorted(point['series_labels'].items()))
        by_series.setdefault(key, []).append(point)
    data = []
    for key, rows in sorted(by_series.items()):
        rows = sorted(rows, key=lambda r: r['timestamp_s'])
        data.append({
            'seriesLabels': dict(key),
            'exemplars': [{
                'labels': dict(sorted(r['exemplar_labels'].items())),
                'value': str(r['exemplar_value']),
                'timestamp': r['timestamp_s'],
            } for r in rows],
        })
    doc = {'status': 'success', 'data': data}
    if warnings is not None:
        doc['warnings'] = warnings
    return json.dumps(doc).encode('utf-8')


class FakeClusterHttp:
    """In-memory 3-node OTLP/export/query_exemplars simulator (no sockets or processes)."""

    def __init__(self):
        self.samples = {}
        self.exemplars = {}
        self.requests = []
        self.write_override = None
        self.export_override = None
        self.exemplars_override = None

    def _decode_otlp(self, body):
        doc = json.loads(body)
        for rm in doc['resourceMetrics']:
            res_attrs = {a['key']: a['value']['stringValue'] for a in rm['resource']['attributes']}
            job = res_attrs['service.name']
            instance = res_attrs['service.instance.id']
            for sm in rm['scopeMetrics']:
                for metric in sm['metrics']:
                    assert metric['name'] == exemplars.OTLP_METRIC
                    assert metric['unit'] == '{sample}'
                    assert metric['sum']['aggregationTemporality'] == 2
                    assert metric['sum']['isMonotonic'] is True
                    for dp in metric['sum']['dataPoints']:
                        attrs = {a['key']: a['value']['stringValue'] for a in dp['attributes']}
                        series_labels = {
                            '__name__': exemplars.METRIC,
                            'job': job,
                            'instance': instance,
                            **attrs,
                        }
                        skey = tuple(sorted(series_labels.items()))
                        ts_ms = int(dp['timeUnixNano']) // 1_000_000
                        val = int(dp['asInt'])
                        self.samples.setdefault(skey, []).append((ts_ms, val))
                        for ex in dp.get('exemplars', []):
                            ex_labels = {
                                'trace_id': ex['traceId'],
                                'span_id': ex['spanId'],
                            }
                            for fa in ex.get('filteredAttributes', []):
                                ex_labels[fa['key']] = fa['value']['stringValue']
                            ex_ts_s = int(ex['timeUnixNano']) // 1_000_000_000
                            self.exemplars.setdefault(skey, []).append({
                                'labels': dict(sorted(ex_labels.items())),
                                'value': str(ex['asDouble']),
                                'timestamp': ex_ts_s,
                            })

    def __call__(self, port, method, path, body=None, headers=None, timeout=10.0):
        self.requests.append((port, method, path, headers or {}, timeout))
        parsed = urlsplit(path)
        if method == 'POST' and parsed.path == '/r/large/api/v1/otlp/v1/metrics':
            if self.write_override is not None:
                res = self.write_override(port, path, body, headers)
                if res is not None:
                    return res
            assert headers == {'Content-Type': 'application/json'}
            self._decode_otlp(body)
            return 200, 'application/json', b'{}'
        if method == 'GET' and parsed.path == '/r/large/api/v1/export':
            if self.export_override is not None:
                res = self.export_override(port, path)
                if res is not None:
                    return res
            qs = parse_qs(parsed.query)
            assert qs == {'match[]': [exemplars.METRIC]}
            lines = []
            for skey, rows in sorted(self.samples.items()):
                lines.append(json.dumps({
                    'metric': dict(skey),
                    'timestamps': [r[0] for r in rows],
                    'values': [r[1] for r in rows],
                }))
            return 200, 'application/json', ('\n'.join(lines) + '\n').encode('utf-8')
        if method == 'GET' and parsed.path == '/r/large/api/v1/query_exemplars':
            if self.exemplars_override is not None:
                res = self.exemplars_override(port, path)
                if res is not None:
                    return res
            qs = parse_qs(parsed.query)
            assert qs['query'] == [exemplars.METRIC]
            start_s = int(qs['start'][0])
            end_s = int(qs['end'][0])
            data = []
            for skey, items in sorted(self.exemplars.items()):
                in_range = [x for x in items if start_s <= x['timestamp'] <= end_s]
                if in_range:
                    data.append({'seriesLabels': dict(skey), 'exemplars': in_range})
            return 200, 'application/json', json.dumps({'status': 'success', 'data': data}).encode()
        raise AssertionError(f'unexpected request: {method} {path}')


class CliAndDefaultPreservationTests(unittest.TestCase):
    def test_defaults_and_108_flags_leave_exemplars_disabled(self):
        argv = ['old', 'new', 'work']
        for extra, down, gateway, check_reads in [
            ([], 1.0, False, False),
            (['--down', '10'], 10.0, False, False),
            (['--gateway'], 1.0, True, False),
            (['--check-reads'], 1.0, False, True),
            (['--gateway', '--check-reads'], 1.0, True, True),
        ]:
            args = probe.parse_args(argv + extra)
            self.assertEqual(
                (args.down, args.gateway, args.check_reads, args.check_exemplars),
                (down, gateway, check_reads, False))

    def test_check_exemplars_enables_explicitly_and_rejects_gateway(self):
        args = probe.parse_args(['old', 'new', 'work', '--check-exemplars'])
        self.assertTrue(args.check_exemplars)
        self.assertFalse(args.gateway)
        args = probe.parse_args(['old', 'new', 'work', '--check-reads', '--check-exemplars'])
        self.assertTrue(args.check_reads)
        self.assertTrue(args.check_exemplars)
        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit) as ctx:
                probe.parse_args(['old', 'new', 'work', '--gateway', '--check-exemplars'])
        self.assertNotEqual(ctx.exception.code, 0)

    def test_failures_helper_keeps_default_behavior_and_checks_exemplars_when_present(self):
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
        passing_ex = dict(base, exemplars={'passed': True, 'issues': []})
        self.assertEqual(probe.failures(passing_ex), [])
        failing_ex = dict(base, exemplars={'passed': False, 'issues': ['unexecuted stage: final']})
        self.assertEqual(probe.failures(failing_ex), ['unexecuted stage: final'])
        tampered_ex = dict(base, exemplars={'passed': False, 'issues': []})
        self.assertTrue(probe.failures(tampered_ex))


class BinaryIdentityTests(unittest.TestCase):
    def test_distinct_sha256_passes_without_guessing_from_version_strings(self):
        # Same version text or missing version text is accepted when binary hashes differ.
        same_ver_a = {'sha256': '1' * 64, 'version': 'hourwing 0.1.0'}
        same_ver_b = {'sha256': '2' * 64, 'version': 'hourwing 0.1.0'}
        self.assertEqual(exemplars.validate_binary_pair(same_ver_a, same_ver_b), [])
        no_ver_a = {'sha256': '1' * 64, 'version': None}
        no_ver_b = {'sha256': '2' * 64, 'version': None}
        self.assertEqual(exemplars.validate_binary_pair(no_ver_a, no_ver_b), [])

    def test_same_binary_restart_is_rejected_even_with_different_version_strings(self):
        bin_a = {'sha256': 'a' * 64, 'version': 'hourwing 0.1.0'}
        bin_b = {'sha256': 'A' * 64, 'version': 'hourwing 0.2.0'}
        issues = exemplars.validate_binary_pair(bin_a, bin_b)
        self.assertEqual(len(issues), 1)
        self.assertIn('same-binary rolling restart', issues[0])

    def test_missing_digest_and_gateway_are_rejected(self):
        issues = exemplars.validate_binary_pair({'sha256': 'short'}, {'sha256': None}, gateway=True)
        self.assertEqual(len(issues), 3)
        self.assertTrue(any('--gateway' in item for item in issues))


class PayloadAndIsolationTests(unittest.TestCase):
    def test_isolated_metric_and_otlp_json_fields_and_rune_budget(self):
        self.assertNotEqual(exemplars.METRIC, probe.METRIC)
        self.assertEqual(exemplars.ENCODING, 'otlp-json')
        seen_traces, seen_spans = set(), set()
        for idx, stage in enumerate(exemplars.expected_stage_names([1, 2, 3])):
            ts = BASE_S + idx * exemplars.STEP_SECONDS
            pts = exemplars.stage_points(idx, stage, ts)
            self.assertEqual(len(pts), 2)
            payload = exemplars.build_otlp_payload(pts)
            rm = payload['resourceMetrics'][0]
            res_keys = [a['key'] for a in rm['resource']['attributes']]
            # Only identifying resource attributes so target_info is not emitted.
            self.assertEqual(res_keys, ['service.name', 'service.instance.id'])
            metric = rm['scopeMetrics'][0]['metrics'][0]
            self.assertEqual(metric['name'], exemplars.OTLP_METRIC)
            self.assertEqual(metric['sum']['aggregationTemporality'], 2)
            self.assertTrue(metric['sum']['isMonotonic'])
            for point in pts:
                self.assertEqual(len(point['trace_id']), 32)
                self.assertEqual(len(point['span_id']), 16)
                self.assertNotIn(point['trace_id'], seen_traces)
                self.assertNotIn(point['span_id'], seen_spans)
                seen_traces.add(point['trace_id'])
                seen_spans.add(point['span_id'])
                runes = sum(len(k) + len(v) for k, v in point['exemplar_labels'].items())
                self.assertLessEqual(runes, 128)


class OtlpWriteVerificationTests(unittest.TestCase):
    def test_otlp_write_receipt_is_strict(self):
        self.assertEqual(
            exemplars.verify_otlp_write(200, 'application/json', b'{}', 0.1),
            ('ok', None, []))
        self.assertEqual(
            exemplars.verify_otlp_write(200, 'application/json; charset=utf-8', b'{}', 0.1),
            ('ok', None, []))

        cases = [
            (200, 'application/json',
             b'{"partialSuccess":{"rejectedDataPoints":"1","errorMessage":"bad"}}', 0.1,
             'partial_success'),
            (200, 'application/json', b'{"partial_success":{"rejected_data_points":1}}', 0.1,
             'partial_success'),
            (200, 'application/json', b'{"partialSuccess":{}}', 0.1, 'partial_success'),
            (200, 'application/json', b'{"unexpected":true}', 0.1, 'error'),
            (200, 'application/x-protobuf', b'{}', 0.1, 'error'),
            (200, 'application/json', b'{bad json', 0.1, 'error'),
            (200, 'application/json', b'{"a":1,"a":2}', 0.1, 'error'),
            (503, 'application/json', b'{"code":14,"message":"busy"}', 0.1, 'error'),
            (504, 'application/json', b'{}', 0.1, 'timeout'),
            (200, 'application/json', b'{}', exemplars.TIMEOUT_S, 'timeout'),
        ]
        for status, ctype, body, elapsed, expected in cases:
            with self.subTest(status=status, ctype=ctype, body=body, elapsed=elapsed):
                outcome, _, issues = exemplars.verify_otlp_write(status, ctype, body, elapsed)
                self.assertEqual(outcome, expected)
                self.assertTrue(issues)


class ExportVerificationTests(unittest.TestCase):
    def setUp(self):
        self.points = (exemplars.stage_points(0, 'from', BASE_S)
                       + exemplars.stage_points(1, 'step-1', BASE_S + 10))

    def test_exact_cumulative_export_passes(self):
        body = make_export_body(self.points)
        self.assertEqual(exemplars.verify_export(200, body, self.points, 0.1), ('ok', []))

    def test_export_failure_modes_are_all_caught(self):
        valid_body = make_export_body(self.points)
        # Missing prior stage's points (only step-1 present)
        only_step1 = make_export_body(exemplars.stage_points(1, 'step-1', BASE_S + 10))
        # Duplicate series line
        dup_series = valid_body + valid_body.splitlines(keepends=True)[0]
        # Duplicate timestamp inside one series
        first_row = json.loads(valid_body.splitlines()[0])
        dup_ts_row = dict(first_row,
                          timestamps=first_row['timestamps'] + [first_row['timestamps'][0]],
                          values=first_row['values'] + [first_row['values'][0]])
        dup_ts = (json.dumps(dup_ts_row) + '\n'
                  + b'\n'.join(valid_body.splitlines()[1:]).decode()).encode()
        # Wrong value
        wrong_val_row = dict(first_row, values=[9999] * len(first_row['values']))
        wrong_val = (json.dumps(wrong_val_row) + '\n'
                     + b'\n'.join(valid_body.splitlines()[1:]).decode()).encode()
        # Wrong timestamp
        wrong_ts_row = dict(first_row, timestamps=[t + 1000 for t in first_row['timestamps']])
        wrong_ts = (json.dumps(wrong_ts_row) + '\n'
                    + b'\n'.join(valid_body.splitlines()[1:]).decode()).encode()
        # Wrong / extra series labels
        extra_series = valid_body + json.dumps({
            'metric': {'__name__': exemplars.METRIC, 'job': 'other'},
            'timestamps': [BASE_S * 1000],
            'values': [1],
        }).encode() + b'\n'
        # Non-int timestamp (bool)
        bool_ts_row = dict(first_row, timestamps=[True] * len(first_row['timestamps']))
        bool_ts = (json.dumps(bool_ts_row) + '\n'
                   + b'\n'.join(valid_body.splitlines()[1:]).decode()).encode()

        cases = [
            (200, b'', 0.1, 'missing'),
            (200, only_step1, 0.1, 'missing'),
            (200, dup_series, 0.1, 'duplicate'),
            (200, dup_ts, 0.1, 'duplicate'),
            (200, wrong_val, 0.1, 'wrong_value'),
            (200, wrong_ts, 0.1, 'wrong_timestamp'),
            (200, extra_series, 0.1, 'wrong_labels'),
            (200, bool_ts, 0.1, 'error'),
            (200, b'{"metric":{"__name__":"x","__name__":"y"},"timestamps":[],"values":[]}\n',
             0.1, 'error'),
            (503, b'unavailable', 0.1, 'error'),
            (504, b'timeout', 0.1, 'timeout'),
            (200, valid_body, exemplars.TIMEOUT_S, 'timeout'),
        ]
        for status, body, elapsed, expected in cases:
            with self.subTest(expected=expected, status=status, elapsed=elapsed):
                outcome, issues = exemplars.verify_export(status, body, self.points, elapsed)
                self.assertEqual(outcome, expected)
                self.assertTrue(issues)


class QueryExemplarsVerificationTests(unittest.TestCase):
    def setUp(self):
        self.points = (exemplars.stage_points(0, 'from', BASE_S)
                       + exemplars.stage_points(1, 'step-1', BASE_S + 10))

    def test_exact_cumulative_exemplars_pass(self):
        body = make_exemplars_body(self.points)
        self.assertEqual(exemplars.verify_exemplars(200, body, self.points, 0.1), ('ok', []))

    def test_exemplar_failure_modes_are_all_caught(self):
        base_doc = json.loads(make_exemplars_body(self.points))

        def mutate(fn):
            doc = json.loads(json.dumps(base_doc))
            fn(doc)
            return json.dumps(doc).encode('utf-8')

        # Missing earlier stage exemplar (e.g. lost across restart)
        only_step1 = make_exemplars_body(exemplars.stage_points(1, 'step-1', BASE_S + 10))
        # Non-empty warnings (best-effort or truncation)
        with_warning = make_exemplars_body(self.points, warnings=['truncated'])
        bad_warning = mutate(lambda d: d.__setitem__('warnings', 'bad'))
        # Wrong trace_id
        wrong_trace = mutate(lambda d: d['data'][0]['exemplars'][0]['labels'].__setitem__(
            'trace_id', 'f' * 32))
        # Wrong span_id
        wrong_span = mutate(lambda d: d['data'][0]['exemplars'][0]['labels'].__setitem__(
            'span_id', 'f' * 16))
        # Wrong exemplar label (stage corrupted)
        wrong_stage_label = mutate(lambda d: d['data'][0]['exemplars'][0]['labels'].__setitem__(
            'stage', 'wrong-stage'))
        # Wrong series label
        wrong_series = mutate(lambda d: d['data'][0]['seriesLabels'].__setitem__('extra', '1'))
        # Wrong timestamp (milliseconds instead of seconds)
        wrong_ts = mutate(lambda d: d['data'][0]['exemplars'][0].__setitem__(
            'timestamp', BASE_S * 1000))
        # Wrong value
        wrong_val = mutate(lambda d: d['data'][0]['exemplars'][0].__setitem__('value', '999.5'))
        # Duplicate exemplar at same timestamp
        dup_ex = mutate(lambda d: d['data'][0]['exemplars'].append(
            dict(d['data'][0]['exemplars'][0])))
        # Duplicate series entry
        dup_series = mutate(lambda d: d['data'].append(dict(d['data'][0])))
        # Non-string value / bool timestamp
        num_val = mutate(lambda d: d['data'][0]['exemplars'][0].__setitem__('value', 1.25))
        bool_ts = mutate(lambda d: d['data'][0]['exemplars'][0].__setitem__('timestamp', True))

        cases = [
            (200, b'{"status":"success","data":[]}', 0.1, 'missing'),
            (200, only_step1, 0.1, 'missing'),
            (200, with_warning, 0.1, 'warning'),
            (200, bad_warning, 0.1, 'error'),
            (200, wrong_trace, 0.1, 'wrong_id'),
            (200, wrong_span, 0.1, 'wrong_id'),
            (200, wrong_stage_label, 0.1, 'wrong_labels'),
            (200, wrong_series, 0.1, 'wrong_labels'),
            (200, wrong_ts, 0.1, 'wrong_timestamp'),
            (200, wrong_val, 0.1, 'wrong_value'),
            (200, dup_ex, 0.1, 'duplicate'),
            (200, dup_series, 0.1, 'duplicate'),
            (200, num_val, 0.1, 'error'),
            (200, bool_ts, 0.1, 'error'),
            (200, b'{"status":"success","data":null}', 0.1, 'error'),
            (200, b'{"status":"error","errorType":"timeout","error":"slow"}', 0.1, 'timeout'),
            (504, b'timeout', 0.1, 'timeout'),
            (200, make_exemplars_body(self.points), exemplars.TIMEOUT_S, 'timeout'),
            (500, b'{"status":"error","error":"boom"}', 0.1, 'error'),
        ]
        for status, body, elapsed, expected in cases:
            with self.subTest(expected=expected, status=status, elapsed=elapsed):
                outcome, issues = exemplars.verify_exemplars(status, body, self.points, elapsed)
                self.assertEqual(outcome, expected)
                self.assertTrue(issues)


class EndToEndOfflineProbeTests(unittest.TestCase):
    def _run_full_roll(self, *, from_bin=FROM_BIN, to_bin=TO_BIN, fake=None,
                       cluster_versions=(1, 1, 1, 1, 2), stages=None):
        fake = fake or FakeClusterHttp()
        tick = [1_000_000_000]

        def clock():
            tick[0] += 5_000_000
            return tick[0]

        checker = exemplars.ExemplarProbe(
            probe.API, [1, 2, 3], from_bin, to_bin,
            call=fake, clock=clock, base_s=BASE_S, timeout_s=10.0, gateway=False)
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
        for (stage_name, write_node, replaced, bmap), cv in zip(schedule, cluster_versions):
            checker.run_stage(
                stage_name, PORTS, write_node=write_node, replaced_node=replaced,
                status_fn=lambda cv=cv: {'raft': {'cluster_version': cv}},
                builds_fn=lambda bmap=bmap: bmap)
        return checker, fake

    def test_full_five_stage_dual_binary_roll_passes_and_has_no_sensitive_fields(self):
        checker, fake = self._run_full_roll()
        report = checker.report()
        self.assertTrue(report['passed'], report['issues'])
        self.assertEqual(report['issues'], [])
        self.assertEqual(report['evidence_kind'], 'dual_binary')
        self.assertTrue(report['distinct_binaries'])
        self.assertEqual(report['expected_stages'], ['from', 'step-1', 'step-2', 'step-3', 'final'])
        self.assertEqual(report['confirmed_stages'], ['from', 'step-1', 'step-2', 'step-3', 'final'])
        self.assertEqual(len(report['stages']), 5)
        self.assertEqual(report['stages'][-1]['confirmed_total'], 10)
        # 5 stages * (1 OTLP write + 3 export reads + 3 query_exemplars reads) = 35 HTTP calls.
        self.assertEqual(len(fake.requests), 35)
        self.assertEqual(len(checker.events), 35)
        # Ensure no external addresses or credential markers appear in receipt or events.
        serialized = json.dumps({'report': report, 'events': checker.events})
        for forbidden in ('http://', 'https://', 'Authorization', 'BEGIN CERTIFICATE', 'secret'):
            self.assertNotIn(forbidden, serialized)

    def test_patch_upgrade_keeping_cluster_version_one_also_passes(self):
        checker, _ = self._run_full_roll(cluster_versions=(1, 1, 1, 1, 1))
        report = checker.report()
        self.assertTrue(report['passed'], report['issues'])

    def test_same_binary_roll_fails_report_even_when_all_http_stages_pass(self):
        checker, _ = self._run_full_roll(from_bin=FROM_BIN, to_bin=dict(FROM_BIN))
        report = checker.report()
        self.assertFalse(report['passed'])
        self.assertEqual(report['evidence_kind'], 'same_binary_restart')
        self.assertFalse(report['distinct_binaries'])
        self.assertTrue(any('same-binary rolling restart' in issue for issue in report['issues']))

    def test_unexecuted_stages_cannot_pass(self):
        partial = [
            ('from', 1, None, {'1': build_report('0.1.0'), '2': build_report('0.1.0'),
                               '3': build_report('0.1.0')}),
            ('step-1', 2, 2, {'1': build_report('0.1.0'), '2': build_report('0.2.0', 2, 2),
                              '3': build_report('0.1.0')}),
        ]
        checker, _ = self._run_full_roll(cluster_versions=(1, 1), stages=partial)
        report = checker.report()
        self.assertFalse(report['passed'])
        for missing in ('step-2', 'step-3', 'final'):
            self.assertTrue(any(f'unexecuted exemplar stage: {missing}' in i
                                for i in report['issues']), report['issues'])

    def test_partial_success_uncertain_write_and_timeout_all_fail(self):
        for kind in ('partial_success', 'connection_reset', 'timeout'):
            with self.subTest(kind=kind):
                fake = FakeClusterHttp()
                writes_seen = [0]

                def write_override(port, path, body, headers):
                    writes_seen[0] += 1
                    if writes_seen[0] == 2:
                        if kind == 'partial_success':
                            return (200, 'application/json',
                                    b'{"partialSuccess":{"rejectedDataPoints":"1"}}')
                        if kind == 'connection_reset':
                            raise ConnectionResetError('reset before response')
                        raise TimeoutError('write timed out')
                    return None

                fake.write_override = write_override
                checker, _ = self._run_full_roll(fake=fake)
                report = checker.report()
                self.assertFalse(report['passed'])
                self.assertNotIn('step-1', report['confirmed_stages'])
                self.assertTrue(any('step-1' in i for i in report['issues']), report['issues'])

    def test_dropped_prior_exemplars_after_restart_fail_readback(self):
        fake = FakeClusterHttp()
        writes_seen = [0]

        def write_override(port, path, body, headers):
            writes_seen[0] += 1
            if writes_seen[0] == 2:
                # Simulate a best-effort node losing pre-upgrade exemplars on restart.
                fake.exemplars.clear()
            return None

        fake.write_override = write_override
        checker, _ = self._run_full_roll(fake=fake)
        report = checker.report()
        self.assertFalse(report['passed'])
        self.assertTrue(any('missing' in i and 'from' in i for i in report['issues']),
                        report['issues'])

    def test_single_node_corrupted_trace_id_fails_roll(self):
        fake = FakeClusterHttp()

        def exemplars_override(port, path):
            if port == PORTS[3]:
                data = []
                for skey, items in sorted(fake.exemplars.items()):
                    mutated = [dict(x, labels=dict(x['labels'], trace_id='0' * 32))
                               for x in items]
                    data.append({'seriesLabels': dict(skey), 'exemplars': mutated})
                return 200, 'application/json', json.dumps({'status': 'success', 'data': data}).encode()
            return None

        fake.exemplars_override = exemplars_override
        checker, _ = self._run_full_roll(fake=fake)
        report = checker.report()
        self.assertFalse(report['passed'])
        self.assertTrue(any('node 3' in i and 'wrong trace/span id' in i
                            for i in report['issues']), report['issues'])

    def test_unavailable_build_identity_fails_stage(self):
        bad_schedule = [
            ('from', 1, None, {'1': build_report('0.1.0'), '2': 'unavailable: peer error',
                               '3': build_report('0.1.0')}),
        ]
        checker, _ = self._run_full_roll(cluster_versions=(1,), stages=bad_schedule)
        report = checker.report()
        self.assertFalse(report['passed'])
        self.assertTrue(any('node 2 build identity unavailable' in i for i in report['issues']),
                        report['issues'])


if __name__ == '__main__':
    unittest.main()
