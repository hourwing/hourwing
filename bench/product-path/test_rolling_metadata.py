"""Offline regression checks for dual-binary rolling-upgrade metric metadata verification."""

import contextlib
import importlib.util
import io
import json
import unittest
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import rolling_exemplars as exemplars
import rolling_histograms as histograms
import rolling_metadata as metadata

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


def build_report(release, peer_max=1, cluster_max=1):
    return {
        'release': release,
        'peer_protocol': {'min': 1, 'max': peer_max},
        'cluster_versions': {'min': 1, 'max': cluster_max},
    }


def make_metadata_body(families, *, warnings=None, status='success', error=None, error_type=None):
    data = {
        family: [
            {'type': kind, 'help': help_text, 'unit': unit}
            for kind, help_text, unit in entries
        ]
        for family, entries in families.items()
    }
    doc = {'status': status, 'data': data}
    if warnings is not None:
        doc['warnings'] = warnings
    if error is not None:
        doc['error'] = error
    if error_type is not None:
        doc['errorType'] = error_type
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
        elif wire_type == 2:
            length, pos = _read_varint(buf, pos)
            val = buf[pos:pos + length]
            pos += length
        else:
            raise AssertionError(f'unexpected wire type {wire_type}')
        yield fno, wire_type, val


def decode_rw1_metadata(compressed):
    """Minimal RW1 snappy-literal + protobuf decoder asserting metadata-only WriteRequests."""
    raw = _decode_snappy_literal(compressed)
    decoded = []
    for fno, wtype, body in _iter_proto(raw):
        assert (fno, wtype) == (3, 2), f'expected MetricMetadata field (3, 2), got {(fno, wtype)}'
        rec = {'family': '', 'type': 'unknown', 'help': '', 'unit': ''}
        for mfno, mwtype, mval in _iter_proto(body):
            if (mfno, mwtype) == (1, 0):
                rec['type'] = metadata.METRIC_CODE_TYPES.get(mval, 'unknown')
            elif (mfno, mwtype) == (2, 2):
                rec['family'] = mval.decode('utf-8')
            elif (mfno, mwtype) == (4, 2):
                rec['help'] = mval.decode('utf-8')
            elif (mfno, mwtype) == (5, 2):
                rec['unit'] = mval.decode('utf-8')
            else:
                raise AssertionError(f'unexpected MetricMetadata field {(mfno, mwtype)}')
        decoded.append(rec)
    return decoded


class CliAndDefaultPreservationTests(unittest.TestCase):
    def test_defaults_and_existing_flags_leave_metadata_disabled(self):
        argv = ['old', 'new', 'work']
        for extra, gateway, reads, ex, nh in [
            ([], False, False, False, False),
            (['--down', '10'], False, False, False, False),
            (['--gateway'], True, False, False, False),
            (['--check-reads'], False, True, False, False),
            (['--gateway', '--check-reads'], True, True, False, False),
            (['--check-exemplars'], False, False, True, False),
            (['--check-native-histograms'], False, False, False, True),
            (['--check-reads', '--check-exemplars', '--check-native-histograms'],
             False, True, True, True),
        ]:
            args = probe.parse_args(argv + extra)
            self.assertEqual(
                (args.gateway, args.check_reads, args.check_exemplars,
                 args.check_native_histograms, args.check_metadata),
                (gateway, reads, ex, nh, False))

    def test_check_metadata_enables_explicitly_combines_checks_and_rejects_gateway(self):
        args = probe.parse_args(['old', 'new', 'work', '--check-metadata'])
        self.assertTrue(args.check_metadata)
        self.assertFalse(args.gateway)
        args = probe.parse_args([
            'old', 'new', 'work', '--check-reads', '--check-exemplars',
            '--check-native-histograms', '--check-metadata',
        ])
        self.assertTrue(args.check_reads)
        self.assertTrue(args.check_exemplars)
        self.assertTrue(args.check_native_histograms)
        self.assertTrue(args.check_metadata)
        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit) as ctx:
                probe.parse_args(['old', 'new', 'work', '--gateway', '--check-metadata'])
        self.assertNotEqual(ctx.exception.code, 0)

    def test_failures_helper_preserves_defaults_and_checks_metadata(self):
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
        passing_meta = dict(base, metadata={'passed': True, 'issues': []})
        self.assertEqual(probe.failures(passing_meta), [])
        failing_meta = dict(base, metadata={
            'passed': False,
            'issues': ['unexecuted metadata stage: final'],
        })
        self.assertEqual(probe.failures(failing_meta), ['unexecuted metadata stage: final'])
        tampered_meta = dict(base, metadata={'passed': False, 'issues': []})
        self.assertEqual(probe.failures(tampered_meta),
                         ['metadata verification failed or incomplete'])


class BinaryIdentityAndRouteTests(unittest.TestCase):
    def test_distinct_sha256_passes_without_guessing_from_version_strings(self):
        same_a = {'sha256': '1' * 64, 'version': 'hourwing 0.1.0'}
        same_b = {'sha256': '2' * 64, 'version': 'hourwing 0.1.0'}
        self.assertEqual(metadata.validate_binary_pair(same_a, same_b), [])
        none_a = {'sha256': '1' * 64, 'version': None}
        none_b = {'sha256': '2' * 64, 'version': None}
        self.assertEqual(metadata.validate_binary_pair(none_a, none_b), [])

    def test_same_binary_restart_and_gateway_are_rejected(self):
        bin_a = {'sha256': 'a' * 64, 'version': 'hourwing 0.1.0'}
        bin_b = {'sha256': 'A' * 64, 'version': 'hourwing 0.2.0'}
        issues = metadata.validate_binary_pair(bin_a, bin_b)
        self.assertEqual(len(issues), 1)
        self.assertIn('same-binary rolling restart', issues[0])
        self.assertIn('metadata', issues[0])
        gw_issues = metadata.validate_binary_pair({'sha256': 'short'}, {'sha256': None},
                                                  gateway=True)
        self.assertEqual(len(gw_issues), 3)
        self.assertTrue(any('--check-metadata' in i and '--gateway' in i for i in gw_issues))

    def test_route_spec_parsing_and_distinct_route_guard(self):
        self.assertEqual(metadata.parse_route_spec('/r/large/api/v1'), {
            'name': 'large',
            'kind': 'explicit',
            'slug': 'large',
            'api': '/r/large/api/v1',
            'exclusive_family': 'rolling_upgrade_meta_only_large',
        })
        self.assertEqual(metadata.parse_route_spec('/api/v1'), {
            'name': 'default',
            'kind': 'default',
            'slug': 'default',
            'api': '/api/v1',
            'exclusive_family': 'rolling_upgrade_meta_only_default',
        })
        self.assertEqual(metadata.parse_route_spec('/r/blue:app/api/v1')['slug'], 'blue_app')
        for bad in ('', '/r//api/v1', '/r/a/b/api/v1', '/other/api/v1', '/r/large'):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    metadata.parse_route_spec(bad)
        with self.assertRaises(ValueError):
            metadata.MetadataProbe('/r/large/api/v1', [1, 2, 3], FROM_BIN, TO_BIN,
                                   isolated_api='/r/large/api/v1')


class WireEncodingTests(unittest.TestCase):
    def test_isolated_families_and_metadata_only_rw1_wire_roundtrip(self):
        for other_metric in (probe.METRIC, exemplars.METRIC, histograms.METRIC):
            self.assertFalse(other_metric.startswith(metadata.FAMILY_PREFIX))
        routes = [metadata.parse_route_spec(probe.API), metadata.parse_route_spec(metadata.DEFAULT_API)]
        seen_shared = {r['name']: set() for r in routes}
        seen_texts = {r['name']: set() for r in routes}
        for idx, stage in enumerate(metadata.expected_stage_names([1, 2, 3])):
            for ridx, rspec in enumerate(routes):
                recs = metadata.stage_records(idx, stage, rspec, ridx)
                self.assertEqual(len(recs), 3)
                wire_bytes = metadata.build_rw1_metadata_payload(recs)
                decoded = decode_rw1_metadata(wire_bytes)
                self.assertEqual(decoded, recs)
                for rec in recs:
                    self.assertTrue(rec['family'].startswith(metadata.FAMILY_PREFIX))
                    seen_texts[rspec['name']].add(rec['help'])
                    seen_texts[rspec['name']].add(rec['unit'])
                shared_tuple = (recs[1]['type'], recs[1]['help'], recs[1]['unit'])
                self.assertNotIn(shared_tuple, seen_shared[rspec['name']])
                seen_shared[rspec['name']].add(shared_tuple)
        self.assertEqual(len(seen_shared['large']), 5)
        self.assertEqual(len(seen_shared['default']), 5)
        self.assertTrue(seen_shared['large'].isdisjoint(seen_shared['default']))
        self.assertTrue(seen_texts['large'].isdisjoint(seen_texts['default']))

    def test_invalid_metadata_records_fail_validation(self):
        with self.assertRaises(ValueError):
            metadata.build_rw1_metadata_payload([])
        bad_cases = [
            {'family': '', 'type': 'gauge', 'help': 'h', 'unit': 'u'},
            {'family': 'm', 'type': 'not_a_kind', 'help': 'h', 'unit': 'u'},
            {'family': 'm', 'type': 'gauge', 'help': 123, 'unit': 'u'},
            {'family': 'm', 'type': 'gauge', 'help': 'h', 'unit': None},
        ]
        for bad in bad_cases:
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    metadata.encode_metric_metadata(bad)


class MetadataVerificationTests(unittest.TestCase):
    def setUp(self):
        self.large_spec = metadata.parse_route_spec('/r/large/api/v1')
        self.default_spec = metadata.parse_route_spec('/api/v1')
        self.large_f0 = metadata.stage_records(0, 'from', self.large_spec, 0)
        self.large_f1 = metadata.stage_records(1, 'step-1', self.large_spec, 0)
        self.default_f0 = metadata.stage_records(0, 'from', self.default_spec, 1)
        self.expected_large = {}
        for rec in self.large_f0 + self.large_f1:
            self.expected_large.setdefault(rec['family'], set()).add(
                (rec['type'], rec['help'], rec['unit']))
        self.other_default = {}
        self.forbidden_texts = set()
        for rec in self.default_f0:
            self.other_default.setdefault(rec['family'], set()).add(
                (rec['type'], rec['help'], rec['unit']))
            self.forbidden_texts.add(rec['help'])
            self.forbidden_texts.add(rec['unit'])

    def test_unfiltered_filtered_and_isolated_happy_paths(self):
        # Unfiltered tolerates unrelated non-probe families (e.g. from --check-exemplars).
        with_unrelated = dict(self.expected_large)
        with_unrelated[exemplars.METRIC] = [('counter', 'otlp exemplar metric', 'sample')]
        body = make_metadata_body(with_unrelated)
        self.assertEqual(
            metadata.verify_metadata_response(
                200, {'content-type': 'application/json'}, body, self.expected_large,
                elapsed_s=0.05, exact_keys=False,
                forbidden_families={self.default_spec['exclusive_family']},
                forbidden_texts=self.forbidden_texts,
                forbidden_entries_by_family=self.other_default),
            ('ok', []))

        # Filtered shared family accepts reversed peer merge order.
        reversed_shared = list(reversed(sorted(self.expected_large[metadata.SHARED_FAMILY])))
        shared_body = make_metadata_body({metadata.SHARED_FAMILY: reversed_shared})
        self.assertEqual(
            metadata.verify_metadata_response(
                200, {}, shared_body,
                {metadata.SHARED_FAMILY: self.expected_large[metadata.SHARED_FAMILY]},
                elapsed_s=0.05, exact_keys=True,
                forbidden_families={self.default_spec['exclusive_family']},
                forbidden_texts=self.forbidden_texts,
                forbidden_entries_by_family=self.other_default),
            ('ok', []))

        # Filtered negative isolation requires empty data map.
        self.assertEqual(
            metadata.verify_metadata_response(
                200, {}, make_metadata_body({}), {},
                elapsed_s=0.05, exact_keys=True,
                forbidden_families={self.default_spec['exclusive_family']},
                forbidden_texts=self.forbidden_texts,
                forbidden_entries_by_family=self.other_default),
            ('ok', []))

    def test_all_metadata_failure_modes_are_caught(self):
        shared_expected = {metadata.SHARED_FAMILY: self.expected_large[metadata.SHARED_FAMILY]}
        shared_list = sorted(self.expected_large[metadata.SHARED_FAMILY])
        default_shared_entry = next(iter(self.other_default[metadata.SHARED_FAMILY]))

        dropped_old_stage = {k: v for k, v in self.expected_large.items() if 'stage_from' not in k}
        dropped_old_shared = {metadata.SHARED_FAMILY: shared_list[1:]}
        duplicated_shared = {metadata.SHARED_FAMILY: shared_list + [shared_list[0]]}
        wrong_type_shared = {
            metadata.SHARED_FAMILY: [('summary', shared_list[0][1], shared_list[0][2]), shared_list[1]],
        }
        wrong_help_shared = {
            metadata.SHARED_FAMILY: [(shared_list[0][0], 'corrupted help', shared_list[0][2]), shared_list[1]],
        }
        wrong_unit_shared = {
            metadata.SHARED_FAMILY: [(shared_list[0][0], shared_list[0][1], 'wrong_unit'), shared_list[1]],
        }
        leaked_shared_entry = {metadata.SHARED_FAMILY: shared_list + [default_shared_entry]}
        leaked_other_family = dict(self.expected_large)
        leaked_other_family[self.default_spec['exclusive_family']] = list(
            self.other_default[self.default_spec['exclusive_family']])
        extra_probe_family = dict(self.expected_large)
        extra_probe_family['rolling_upgrade_meta_phantom'] = [('gauge', 'phantom', 'u')]
        filter_ignored = {
            metadata.SHARED_FAMILY: shared_list,
            exemplars.METRIC: [('counter', 'unrelated', 'u')],
        }

        cases = [
            ('unfiltered dropped old stage', False, self.expected_large,
             200, {}, make_metadata_body(dropped_old_stage), 0.05, 'missing'),
            ('filtered dropped old shared entry', True, shared_expected,
             200, {}, make_metadata_body(dropped_old_shared), 0.05, 'missing'),
            ('filtered empty data', True, shared_expected,
             200, {}, make_metadata_body({}), 0.05, 'missing'),
            ('duplicate shared entry', True, shared_expected,
             200, {}, make_metadata_body(duplicated_shared), 0.05, 'duplicate'),
            ('wrong type', True, shared_expected,
             200, {}, make_metadata_body(wrong_type_shared), 0.05, 'wrong_entry'),
            ('wrong help', True, shared_expected,
             200, {}, make_metadata_body(wrong_help_shared), 0.05, 'wrong_entry'),
            ('wrong unit', True, shared_expected,
             200, {}, make_metadata_body(wrong_unit_shared), 0.05, 'wrong_entry'),
            ('route leak shared entry', True, shared_expected,
             200, {}, make_metadata_body(leaked_shared_entry), 0.05, 'route_leak'),
            ('route leak exclusive family unfiltered', False, self.expected_large,
             200, {}, make_metadata_body(leaked_other_family), 0.05, 'route_leak'),
            ('route leak exclusive family isolated', True, {},
             200, {}, make_metadata_body({
                 self.default_spec['exclusive_family']: list(
                     self.other_default[self.default_spec['exclusive_family']])}), 0.05, 'route_leak'),
            ('extra probe family unfiltered', False, self.expected_large,
             200, {}, make_metadata_body(extra_probe_family), 0.05, 'extra'),
            ('filter ignored unrelated family', True, shared_expected,
             200, {}, make_metadata_body(filter_ignored), 0.05, 'extra'),
            ('json warning', True, shared_expected,
             200, {}, make_metadata_body(shared_expected, warnings=['partial']), 0.05, 'warning'),
            ('http warning header', True, shared_expected,
             200, {'Warning': '299 - "stale"'}, make_metadata_body(shared_expected), 0.05, 'warning'),
            ('bad warnings field', True, shared_expected,
             200, {}, make_metadata_body(shared_expected, warnings='bad'), 0.05, 'error'),
            ('missing unit field', True, shared_expected,
             200, {}, json.dumps({'status': 'success', 'data': {
                 metadata.SHARED_FAMILY: [{'type': 'gauge', 'help': 'h'}]}}).encode(), 0.05, 'error'),
            ('duplicate json key', True, shared_expected,
             200, {}, b'{"status":"success","status":"success","data":{}}', 0.05, 'error'),
            ('http 404 unsupported', True, shared_expected,
             404, {}, b'not found', 0.05, 'error'),
            ('timeout errorType', True, shared_expected,
             200, {}, make_metadata_body({}, status='error', error='slow', error_type='timeout'),
             0.05, 'timeout'),
            ('http 504 timeout', True, shared_expected,
             504, {}, b'timeout', 0.05, 'timeout'),
            ('elapsed timeout', True, shared_expected,
             200, {}, make_metadata_body(shared_expected), metadata.TIMEOUT_S, 'timeout'),
        ]
        for label, exact, expected, status, headers, body, elapsed, want in cases:
            with self.subTest(label=label):
                got, issues = metadata.verify_metadata_response(
                    status, headers, body, expected,
                    elapsed_s=elapsed, exact_keys=exact,
                    forbidden_families={self.default_spec['exclusive_family']},
                    forbidden_texts=self.forbidden_texts,
                    forbidden_entries_by_family=self.other_default)
                self.assertEqual(got, want, f'{label}: {issues}')
                self.assertTrue(issues)


class ProbeLifecycleTests(unittest.TestCase):
    def _run_stages(self, *, from_bin=FROM_BIN, to_bin=TO_BIN, isolated_api=metadata.DEFAULT_API,
                    stages=None, write_hook=None, read_hook=None):
        primary_spec = metadata.parse_route_spec(probe.API)
        iso_spec = metadata.parse_route_spec(isolated_api)
        by_api = {primary_spec['api']: {}, iso_spec['api']: {}}
        # Pre-seed an unrelated family on /r/large/api/v1 as if --check-exemplars is also running.
        by_api[primary_spec['api']][exemplars.METRIC] = [
            ('counter', 'co-running exemplar probe metric', 'sample'),
        ]
        calls = []
        tick = [1_000_000_000]

        def clock():
            tick[0] += 5_000_000
            return tick[0]

        def fake_call(port, method, path, body=None, headers=None, timeout=10.0):
            calls.append((port, method, path, headers or {}, timeout))
            parsed = urlsplit(path)
            for api_prefix in by_api:
                if method == 'POST' and parsed.path == api_prefix + '/write':
                    if write_hook is not None:
                        override = write_hook(port, api_prefix, path, body, headers)
                        if override is not None:
                            return override
                    self.assertEqual(headers, metadata.RW1_HEADERS)
                    store = by_api[api_prefix]
                    for rec in decode_rw1_metadata(body):
                        bucket = store.setdefault(rec['family'], [])
                        item = (rec['type'], rec['help'], rec['unit'])
                        if item not in bucket:
                            bucket.append(item)
                    return 204, {}, b''
                if method == 'GET' and parsed.path == api_prefix + '/metadata':
                    if read_hook is not None:
                        override = read_hook(port, api_prefix, path, by_api)
                        if override is not None:
                            return override
                    qs = parse_qs(parsed.query)
                    store = by_api[api_prefix]
                    if 'metric' in qs:
                        metric = qs['metric'][0]
                        selected = {metric: list(store[metric])} if metric in store else {}
                    else:
                        selected = {k: list(v) for k, v in store.items()}
                    return 200, {'content-type': 'application/json'}, make_metadata_body(selected)
            raise AssertionError(f'unexpected request: {method} {path}')

        checker = metadata.MetadataProbe(
            probe.API, [1, 2, 3], from_bin, to_bin,
            isolated_api=isolated_api, call=fake_call, clock=clock,
            timeout_s=10.0, gateway=False)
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
        return checker, calls, by_api

    def test_full_five_stage_dual_binary_roll_passes_with_default_and_explicit_isolation(self):
        for iso_api, iso_name in ((metadata.DEFAULT_API, 'default'), ('/r/tenant-b/api/v1', 'tenant-b')):
            with self.subTest(iso_api=iso_api):
                checker, calls, by_api = self._run_stages(isolated_api=iso_api)
                report = checker.report()
                self.assertTrue(report['passed'], report['issues'])
                self.assertEqual(report['issues'], [])
                self.assertEqual(report['evidence_kind'], 'dual_binary')
                self.assertTrue(report['distinct_binaries'])
                self.assertEqual(report['expected_stages'],
                                 ['from', 'step-1', 'step-2', 'step-3', 'final'])
                self.assertEqual(report['confirmed_stages'],
                                 ['from', 'step-1', 'step-2', 'step-3', 'final'])
                # 5 stages * (2 routes * 2 RW1 writes + 2 routes * 3 nodes * 3 GETs) = 110 calls.
                self.assertEqual(len(calls), 110)
                self.assertEqual(len(checker.events), 110)
                final_counts = report['stages'][-1]['confirmed_counts']
                for rname in ('large', iso_name):
                    # 5 stage families + 1 shared family + 1 exclusive family = 7 families;
                    # 5 + 5 + 1 = 11 deduplicated entries despite duplicate re-sends.
                    self.assertEqual(final_counts[rname], {
                        'families': 7, 'entries': 11, 'shared_entries': 5,
                    })
                self.assertEqual(len(by_api[probe.API][metadata.SHARED_FAMILY]), 5)
                self.assertEqual(len(by_api[iso_api][metadata.SHARED_FAMILY]), 5)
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
            self.assertTrue(any(f'unexecuted metadata stage: {missing}' in i
                                for i in report['issues']), report['issues'])

    def test_write_failures_dedup_failure_dropped_old_record_and_route_leak_fail(self):
        # 1. Primary RW1 write fails on step-1.
        write_count = [0]

        def fail_step1_primary(port, api_prefix, path, body, headers):
            write_count[0] += 1
            if write_count[0] == 5:
                return 503, {}, b'quorum unavailable'
            return None

        checker, _, _ = self._run_stages(write_hook=fail_step1_primary)
        report = checker.report()
        self.assertFalse(report['passed'])
        self.assertNotIn('step-1', report['confirmed_stages'])
        self.assertTrue(any('step-1' in i and '503' in i for i in report['issues']),
                        report['issues'])

        # 2. Duplicate re-send RW1 write fails on from.
        dup_count = [0]

        def fail_first_duplicate(port, api_prefix, path, body, headers):
            dup_count[0] += 1
            if dup_count[0] == 2:
                return 503, {}, b'duplicate write refused'
            return None

        checker, _, _ = self._run_stages(write_hook=fail_first_duplicate)
        report = checker.report()
        self.assertFalse(report['passed'])
        self.assertNotIn('from', report['confirmed_stages'])
        self.assertTrue(any('from' in i and '503' in i for i in report['issues']),
                        report['issues'])

        # 3. Node 3 fails to deduplicate shared family on step-2.
        def duplicate_on_node3(port, api_prefix, path, by_api):
            if (port == PORTS[3] and api_prefix == probe.API
                    and f'metric={metadata.SHARED_FAMILY}' in path
                    and len(by_api[api_prefix].get(metadata.SHARED_FAMILY, [])) >= 3):
                rows = list(by_api[api_prefix][metadata.SHARED_FAMILY])
                rows.append(rows[0])
                return 200, {'content-type': 'application/json'}, make_metadata_body({
                    metadata.SHARED_FAMILY: rows,
                })
            return None

        checker, _, _ = self._run_stages(read_hook=duplicate_on_node3)
        report = checker.report()
        self.assertFalse(report['passed'])
        self.assertTrue(any('node 3' in i and 'duplicate entry' in i for i in report['issues']),
                        report['issues'])

        # 4. Node 2 drops old `from` shared description at step-2.
        def drop_from_entry_on_node2(port, api_prefix, path, by_api):
            if (port == PORTS[2] and api_prefix == probe.API
                    and f'metric={metadata.SHARED_FAMILY}' in path
                    and len(by_api[api_prefix].get(metadata.SHARED_FAMILY, [])) >= 3):
                rows = list(by_api[api_prefix][metadata.SHARED_FAMILY])[1:]
                return 200, {'content-type': 'application/json'}, make_metadata_body({
                    metadata.SHARED_FAMILY: rows,
                })
            return None

        checker, _, _ = self._run_stages(read_hook=drop_from_entry_on_node2)
        report = checker.report()
        self.assertFalse(report['passed'])
        self.assertTrue(any('node 2' in i and 'missing expected entries' in i
                            for i in report['issues']), report['issues'])

        # 5. Node 3 leaks default route's exclusive family into /r/large.
        def leak_default_into_large(port, api_prefix, path, by_api):
            if (port == PORTS[3] and api_prefix == probe.API
                    and 'rolling_upgrade_meta_only_default' in path):
                leaked = list(by_api[metadata.DEFAULT_API].get(
                    'rolling_upgrade_meta_only_default', []))
                if leaked:
                    return 200, {'content-type': 'application/json'}, make_metadata_body({
                        'rolling_upgrade_meta_only_default': leaked,
                    })
            return None

        checker, _, _ = self._run_stages(read_hook=leak_default_into_large)
        report = checker.report()
        self.assertFalse(report['passed'])
        self.assertTrue(any('node 3' in i and 'leaked forbidden route family' in i
                            for i in report['issues']), report['issues'])

        # 6. Build lacking /api/v1/metadata returns 404 -> specific failure.
        def unsupported_metadata_endpoint(port, api_prefix, path, by_api):
            return 404, {}, b'not found'

        checker, _, _ = self._run_stages(read_hook=unsupported_metadata_endpoint)
        report = checker.report()
        self.assertFalse(report['passed'])
        self.assertTrue(any('HTTP 404' in i for i in report['issues']), report['issues'])


if __name__ == '__main__':
    unittest.main()
