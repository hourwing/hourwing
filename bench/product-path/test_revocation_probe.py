"""Offline checks for the revocation probe's measurements and verdict."""

import importlib.util
import unittest
from pathlib import Path

spec = importlib.util.spec_from_file_location(
    'revocation_probe', Path(__file__).resolve().with_name('revocation-probe.py'))
probe = importlib.util.module_from_spec(spec)
spec.loader.exec_module(probe)


def write(start, ingress, code=204, end=None):
    return (start, start + 0.01 if end is None else end, ingress, code,
            None if code == 204 else 'peer connection lost')


def summary(refused=0):
    return {'refused': refused}


def passing():
    phase = {'applied_s': {'1': 2.1, '2': 2.3, '3': 1.9},
             'closed_connections': {'1': 1, '2': 2, '3': 1}, 'replacement_ready_s': 0.4}
    gateway = dict(phase, cut={'first_refusal_s': 2.2, 'last_ack_s': 2.1, 'acks_after_refusal': 0},
                   writes_while_revoked={'gateway': summary(40), 'node-1': summary(),
                                         'node-2': summary(), 'all': summary(40)},
                   replacement_first_ack_s=0.5)
    node = dict(phase, applied_s={'1': 2.0, '2': 2.2}, closed_connections={'1': 3, '2': 2},
                failed_over_s=9.5, settled_s=31.0)
    return {'gateway': gateway, 'node': node, 'writes': {'204': 900, '503': 60},
            'final': {'ledger': {'verified': 900, 'unacknowledged_visible': 2},
                      'pairs': probe.TABLETS}}


class MeasurementTests(unittest.TestCase):
    def test_the_cut_is_the_first_refusal_after_the_revocation(self):
        records = [write(9.0, 'gateway'), write(10.5, 'gateway'), write(11.0, 'node-1'),
                   write(12.0, 'gateway', 503), write(12.5, 'gateway', 503),
                   write(13.0, 'node-1'), write(20.0, 'gateway')]
        cut = probe.gateway_cut(records, revoked=10.0, restarted=19.0)
        self.assertEqual(cut, {'first_refusal_s': 2.01, 'last_ack_s': 0.51,
                               'acks_after_refusal': 0})
        self.assertEqual(probe.first_ack(records, 'gateway', 19.0), 1.01)
        self.assertIsNone(probe.first_ack(records, 'node-2', 0.0))

    def test_an_acknowledgement_after_the_refusal_is_counted(self):
        records = [write(12.0, 'gateway', 503), write(13.0, 'gateway')]
        cut = probe.gateway_cut(records, revoked=10.0, restarted=19.0)
        self.assertEqual(cut['acks_after_refusal'], 1)
        self.assertIsNone(probe.gateway_cut([write(12.0, 'gateway')], 10.0, 19.0)
                          ['first_refusal_s'])

    def test_writes_are_summarized_per_ingress_and_overall(self):
        records = [write(1.0, 'gateway'), write(2.0, 'gateway', 503), write(2.5, 'node-1')]
        found = probe.by_ingress(records, 0.0, 3.0, 0.0)
        self.assertEqual(sorted(found), ['all', 'gateway', 'node-1'])
        self.assertEqual((found['gateway']['attempts'], found['gateway']['refused']), (2, 1))
        self.assertEqual((found['node-1']['refused'], found['all']['attempts']), (0, 3))

    def test_closed_connections_compare_two_snapshots(self):
        key = probe.COUNTERS[3]
        before = {'1': {key: 1}, '2': {key: 0}, '3': 'unavailable'}
        after = {'1': {key: 3}, '2': {key: 0}, '3': {key: 5}}
        self.assertEqual(probe.closed(before, after, [1, 2, 3]), {'1': 2, '2': 0})

    def test_failover_needs_a_leased_pair_away_from_the_revoked_node(self):
        def tablet(primary, secondary, lease=True):
            return {'primary_node': primary, 'secondary_node': secondary,
                    'primary_lease_valid': lease, 'secondary_caught_up': False}
        pairs = [(1, 2), (2, 1)]
        moved = {'tablets': [tablet(*pairs[k % 2]) for k in range(probe.TABLETS)]}
        self.assertTrue(probe.failed_over(moved, 3))
        for broken in (tablet(1, 3), tablet(3, 1), tablet(1, None), tablet(1, 2, lease=False)):
            data = {'tablets': moved['tablets'][1:] + [broken]}
            self.assertFalse(probe.failed_over(data, 3), broken)
        self.assertFalse(probe.failed_over({'tablets': moved['tablets'][1:]}, 3))


class VerdictTests(unittest.TestCase):
    def test_a_complete_run_passes(self):
        self.assertEqual(probe.failures(passing(), 10.0), [])

    def test_each_broken_guarantee_fails_the_run(self):
        cases = {
            'did not apply': lambda r: r['node']['applied_s'].update({'2': None}),
            'closed no connection': lambda r: r['gateway']['closed_connections'].update({'1': 0}),
            'succeeded after the refusal': lambda r: r['gateway']['cut'].update(
                {'acks_after_refusal': 3}),
            'never refused': lambda r: r['gateway']['cut'].update({'first_refusal_s': None}),
            'through node-1 failed': lambda r: r['gateway']['writes_while_revoked'].update(
                {'node-1': summary(1)}),
            'did not serve': lambda r: r['node'].update({'replacement_ready_s': None}),
            'did not fail over': lambda r: r['node'].update({'failed_over_s': None}),
            'no even placement': lambda r: r['node'].update({'settled_s': None}),
            'acknowledgement check': lambda r: r['final']['ledger'].update({'verified': 899}),
            'replica check': lambda r: r['final'].update({'pairs': 'failed: divergent'}),
            'node phase did not run': lambda r: r.pop('node'),
        }
        for expected, breaks in cases.items():
            result = passing()
            breaks(result)
            found = probe.failures(result, 10.0)
            self.assertTrue(any(expected in failure for failure in found), (expected, found))

    def test_a_late_application_fails_the_run(self):
        result = passing()
        result['gateway']['applied_s']['3'] = 12.0
        self.assertTrue(probe.failures(result, 10.0))


if __name__ == '__main__':
    unittest.main()
