"""Offline checks for the rolling-upgrade gate's measurements and verdict."""

import importlib.util
import json
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

import rolling_reads as reads

spec = importlib.util.spec_from_file_location(
    'rolling_upgrade', Path(__file__).resolve().with_name('rolling-upgrade.py'))
probe = importlib.util.module_from_spec(spec)
spec.loader.exec_module(probe)


def tablet(primary, secondary, **fields):
    row = dict(primary_node=primary, secondary_node=secondary, primary_lease_valid=True,
               primary_caught_up=True, secondary_caught_up=True)
    row.update(fields)
    return row


def status(tablets, expansion=None):
    return {'tablets': tablets, 'raft': {'expansion': expansion}}


def balanced():
    pairs = [(1, 2), (2, 3), (3, 1)]
    return [tablet(*pairs[k % 3]) for k in range(probe.TABLETS)]


def step(index, node):
    return {'index': index, 'node': node, 'exit_status': 0, 'audit': {'issues': []},
            'departure': {'longest_burst_s': 0.0}, 'return': {'longest_burst_s': 0.25}}


def passing():
    return {'nodes': [1, 2, 3], 'max_burst_s': 1.0,
            'steps': [step(1, 2), step(2, 3), step(3, 1)],
            'overall': {'longest_burst_s': 0.25}, 'writes': {'204': 100, '503': 2},
            'final': {'even': True, 'placement': [[11, 11, 10], [10, 11, 11]],
                      'ledger': {'verified': 100, 'unacknowledged_visible': 1},
                      'pairs': probe.TABLETS}}


class MeasurementTests(unittest.TestCase):
    def test_refusals_closer_than_the_gap_form_one_burst(self):
        self.assertEqual(probe.bursts([(3.0, 3.5), (1.0, 1.25), (1.75, 2.0), (2.5, 2.75)]),
                         [[1.0, 3.5, 4]])
        self.assertEqual(probe.bursts([(1.0, 1.25), (2.25, 2.5)]),
                         [[1.0, 1.25, 1], [2.25, 2.5, 1]])
        self.assertEqual(probe.bursts([]), [])

    def test_phase_counts_writes_that_start_inside_the_window(self):
        records = [
            (100.0, 100.125, 204, None),
            (100.5, 100.625, 503, 'lost'),
            (101.0, 101.25, 503, 'lost'),
            (103.0, 103.125, 503, 'prefix'),
            (104.0, 105.5, 204, None),
            (104.5, 104.75, 204, None),
            (105.0, 105.125, 503, 'later'),
            (99.5, 100.25, 503, 'earlier'),
        ]
        self.assertEqual(probe.phase(records, 100.0, 105.0, 100.0), {
            'attempts': 6,
            'refused': 3,
            'bursts': [[0.5, 1.25, 2], [3.0, 3.12, 1]],
            'longest_burst_s': 0.75,
            'longest_without_ack_s': 4.62,
            'slowest_write_s': 1.5,
            'errors': {'lost': 2, 'prefix': 1},
        })

    def test_an_empty_window_has_no_acknowledgement_for_its_whole_length(self):
        self.assertEqual(probe.phase([], 10.0, 12.5, 10.0)['longest_without_ack_s'], 2.5)


def write(seq=37, status=204, writer=2):
    return dict(writer=writer, seq=seq, timestamp_s=1700000000 + seq, status=status,
                end_ns=1000 + seq)


def matrix(*rows):
    return json.dumps(dict(status='success', data=dict(resultType='matrix', result=rows))).encode()


class ReadTests(unittest.TestCase):
    def setUp(self):
        self.labels = {'__name__': 'rolling_upgrade', 'w': '2', 's': '5'}
        self.point = dict(metric=self.labels, values=[[1700000037, '37']])
        self.get = Mock(return_value=(200, matrix(self.point)))
        self.writers = probe.Writers({1: 9001, 2: 9002, 3: 9003})
        self.reader = reads.Reader(self.writers, self.get, probe.API, probe.METRIC, probe.TABLETS,
                                   gateway=False)

    def test_default_and_ci_invocations_have_no_reader(self):
        argv = ['old', 'new', 'work']
        for extra, down, gateway in [([], 1, False), (['--down', '10'], 10, False),
                                     (['--gateway'], 1, True)]:
            args = probe.parse_args(argv + extra)
            self.assertEqual((args.down, args.gateway, args.check_reads), (down, gateway, False))
            args = probe.parse_args(argv + extra + ['--check-reads'])
            self.assertEqual((args.down, args.gateway, args.check_reads), (down, gateway, True))

    def test_only_completed_204s_supply_exact_raw_sample_queries(self):
        self.writers.raw.extend([write(35, -1), write(36, 503)])
        self.reader.probe()
        self.get.assert_not_called()
        self.writers.raw.extend([write(), write(38, 429)])
        self.writers.avoid(1)
        self.reader.probe()
        self.get.assert_called_once()
        port, path = self.get.call_args.args
        self.assertEqual(port, 9002)
        self.assertEqual(urlsplit(path).path, '/r/large/api/v1/query')
        self.assertEqual(parse_qs(urlsplit(path).query),
                         {'query': ['rolling_upgrade{w="2",s="5"}[1s]'], 'time': ['1700000037']})
        row, = self.reader.records
        self.assertEqual((row['ingress'], row['node'], row['seq'], row['outcome']),
                         ('direct', 2, 37, 'ok'))
        self.assertEqual(row['ack_ns'], write()['end_ns'])
        self.assertLessEqual(row['ack_ns'], row['start_ns'])
        self.writers.restore(1)
        self.writers.raw.extend([write(69), write(70, 503)])
        self.get.return_value = 200, matrix(dict(metric=self.labels, values=[[1700000069, '69']]))
        self.reader.probe()
        self.get.return_value = 200, matrix(self.point)
        self.reader.probe()
        self.assertEqual([(r['seq'], r['outcome']) for r in self.reader.records],
                         [(37, 'ok'), (69, 'ok'), (37, 'ok')])

    def test_gateway_is_the_only_target_and_writer_stop_stops_the_thread(self):
        writers = probe.Writers({0: 9090})
        self.addCleanup(writers.stop)
        writers.raw.append(write())
        writers.avoid(2)

        def get(port, path, timeout):
            writers.stopped.set()
            return 200, matrix(self.point)

        reader = reads.Reader(writers, Mock(side_effect=get), probe.API, probe.METRIC,
                              probe.TABLETS, gateway=True)
        reader.start()
        reader.join(timeout=2)
        self.assertFalse(reader.is_alive())
        self.assertIsNone(reader.error)
        reader.get.assert_called_once()
        self.assertEqual(reader.get.call_args.args[0], 9090)
        self.assertEqual(reader.get.call_args.kwargs['timeout'], reads.TIMEOUT_S)
        self.assertEqual((reader.records[0]['ingress'], reader.records[0]['node']), ('gateway', 0))

    def test_a_future_acknowledgement_never_becomes_a_read(self):
        self.writers.raw.append(write())
        with patch.object(reads.time, 'monotonic_ns', return_value=1000):
            with self.assertRaisesRegex(RuntimeError, 'precedes write acknowledgement'):
                self.reader.probe()
        self.get.assert_not_called()
        self.assertEqual(self.reader.records, [])

    def test_http_and_promql_outcomes_are_disjoint_and_strict(self):
        cases = [
            (200, matrix(self.point), 'ok'),
            (200, matrix(), 'empty'),
            (200, matrix(dict(self.point, values=[])), 'empty'),
            (200, matrix(self.point, self.point), 'wrong'),
            (200, matrix(dict(self.point, metric=dict(self.labels, w='1'))), 'wrong'),
            (200, matrix(dict(self.point, values=[[1700000005, '37']])), 'wrong'),
            (200, matrix(dict(self.point, values=[[1700000037, '5']])), 'wrong'),
            (200, matrix(dict(self.point, values=[[1700000037, 'NaN']])), 'wrong'),
            (200, matrix(dict(self.point, values=[[1700000037, '37', '37']])), 'error'),
            (200, matrix(dict(self.point, values=self.point['values'] * 2)), 'wrong'),
            (200, b'{"status":"success","data":{"resultType":"vector","result":[]}}', 'error'),
            (200, b'{"status":"error","errorType":"execution"}', 'error'),
            (200, b'incomplete', 'error'),
            (503, matrix(self.point), 'error'),
            (503, b'{"status":"error","errorType":"timeout"}', 'timeout'),
            (504, b'gateway timeout', 'timeout'),
        ]
        for status, body, expected in cases:
            with self.subTest(status=status, body=body):
                self.assertEqual(reads.outcome(status, body, self.labels, 1700000037, 37), expected)

    def test_timeouts_and_connection_errors_are_never_retried_or_erased(self):
        self.writers.raw.append(write())
        self.get.side_effect = [TimeoutError(), ConnectionResetError(), (200, matrix(self.point)),
                                (200, matrix(self.point))]
        with patch.object(reads.time, 'monotonic_ns', side_effect=[
                2000, 2100, 2200, 2300, 2400, 3000000000, 3000000100, 3000000200]):
            for count in range(1, 5):
                self.reader.probe()
                self.assertEqual(self.get.call_count, count)
        self.assertEqual([row['outcome'] for row in self.reader.records],
                         ['timeout', 'error', 'timeout', 'ok'])

    def test_read_windows_use_start_time_and_include_pauses_and_late_failures(self):
        self.writers.origin = 10
        self.reader.ended = 19
        steps = [step(1, 2), step(2, 3)]
        windows = [(11, 13, 14, 12), (15, 17, 18, 16)]
        kinds = ['ok', 'error', 'ok', 'wrong', 'timeout', 'ok', 'empty', 'ok', 'ok']
        self.reader.records = [dict(start_ns=t * 10**9, end_ns=(t + 1) * 10**9,
                                    outcome=kind, node=1)
                               for t, kind in enumerate(kinds, 10)]
        report = self.reader.report(steps, windows)
        self.assertEqual(report['before']['attempts'], 1)
        first, second = report['steps']
        self.assertEqual(first['departure']['error'], 1)
        self.assertEqual(first['departure']['after_signal']['ok'], 1)
        self.assertEqual(first['return']['wrong'], 1)
        self.assertEqual(first['between']['timeout'], 1)
        self.assertEqual(second['departure']['empty'], 1)
        self.assertEqual(second['return']['ok'], 1)
        self.assertEqual(report['after']['ok'], 1)
        self.assertEqual(report['overall']['by_node'], {'1': 9})
        self.assertEqual(report['overall']['ok'], 5)
        self.assertIn('4 failed reads', report['issues'][0])
        for row in self.reader.records:
            row['outcome'] = 'ok'
        self.assertEqual(self.reader.report(steps, windows)['issues'], [])

    def test_no_requests_during_outage_or_return_cannot_pass_on_final_success(self):
        self.writers.origin = 10
        self.reader.ended = 16
        self.reader.records = [dict(start_ns=t * 10**9, outcome='ok', node=1) for t in (10, 11, 15)]
        report = self.reader.report([step(1, 2)], [(11, 13, 14, 12)])
        self.assertEqual(len(report['issues']), 2)
        self.assertIn('after SIGTERM', report['issues'][0])
        self.assertIn('return', report['issues'][1])
        self.assertEqual(report['steps'][0]['return']['longest_without_start_s'], 1)
        self.reader.records.clear()
        self.reader.error = 'reader crashed'
        issues = self.reader.report([step(1, 2)], [(11, 13, 14, 12)])['issues']
        for text in ('reader crashed', 'before replacement', 'departure', 'after replacement'):
            self.assertTrue(any(text in issue for issue in issues), issues)


class PlacementTests(unittest.TestCase):
    def test_counts_and_evenness_per_role(self):
        counts = probe.placement(balanced(), [1, 2, 3])
        self.assertEqual(counts, [[11, 11, 10], [10, 11, 11]])
        self.assertTrue(probe.even(counts))
        self.assertFalse(probe.even([[12, 10, 10], [10, 11, 11]]))
        self.assertFalse(probe.even([[0, 21, 11], [0, 11, 21]]))

    def test_coverage_needs_every_tablet_leased_caught_up_on_two_processes(self):
        self.assertTrue(probe.covered(status(balanced())))
        broken = {
            'missing tablet': status(balanced()[1:]),
            'plan in progress': status(balanced(), expansion={'kind': 'rebalance'}),
            'lapsed lease': status([tablet(1, 2, primary_lease_valid=False)] + balanced()[1:]),
            'secondary behind': status([tablet(1, 2, secondary_caught_up=False)]
                                       + balanced()[1:]),
            'no secondary': status([tablet(1, None)] + balanced()[1:]),
            'one process': status([tablet(1, 1)] + balanced()[1:]),
        }
        for name, data in broken.items():
            with self.subTest(name=name):
                self.assertFalse(probe.covered(data))


class VerdictTests(unittest.TestCase):
    def test_strict_unrounded_limit(self):
        result = passing()
        for duration, passes in [(0.9999, True), (1.0, False)]:
            result['overall'] = probe.phase([(0, duration, 503, 'lost')], 0, 2, 0)
            self.assertEqual(not probe.failures(result), passes)

    def test_a_clean_run_passes(self):
        self.assertEqual(probe.failures(passing()), [])

    def test_every_failed_bound_is_reported(self):
        cases = {
            'step 3 (node 1): did not settle': lambda r: r['steps'][2].update(
                error='did not settle within 120 s'),
            'step 1 (node 2): exit status 1': lambda r: r['steps'][0].update(exit_status=1),
            'step 2 (node 3): departure refusals lasted 1.5 s': lambda r: r['steps'][1][
                'departure'].update(longest_burst_s=1.5),
            'step 2 (node 3): no return measurement': lambda r: r['steps'][1].pop('return'),
            'step 1 (node 2): no audit': lambda r: r['steps'][0].pop('audit'),
            'step 1 (node 2): copied history': lambda r: r['steps'][0].update(
                audit={'issues': ['copied history']}),
            'not every process was replaced': lambda r: r['steps'].pop(),
            'refusals lasted 2.0 s in the whole run': lambda r: r['overall'].update(
                longest_burst_s=2.0),
            'final: RuntimeError': lambda r: r['final'].update(error='RuntimeError: boom'),
            'uneven or incomplete final placement': lambda r: r['final'].update(even=False),
            'acknowledgement check failed': lambda r: r['final']['ledger'].update(verified=99),
            'replica check failed': lambda r: r['final'].update(pairs='failed: divergent'),
            'shutdown: stuck': lambda r: r.update(shutdown_error='stuck'),
        }
        for expected, damage in cases.items():
            with self.subTest(expected=expected):
                result = passing()
                damage(result)
                found = probe.failures(result)
                self.assertTrue(any(reason.startswith(expected) for reason in found), found)

    def test_a_missing_ledger_or_overall_measurement_fails(self):
        for key in ('ledger', 'overall'):
            with self.subTest(key=key):
                result = passing()
                if key == 'ledger':
                    result['final'].pop('ledger')
                else:
                    result.pop('overall')
                self.assertTrue(probe.failures(result))


if __name__ == '__main__':
    unittest.main()
