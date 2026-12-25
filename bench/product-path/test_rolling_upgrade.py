"""Offline checks for the rolling-upgrade gate's measurements and verdict."""

import importlib.util
import unittest
from pathlib import Path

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
