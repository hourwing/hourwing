"""Offline checks for the failure gate's ledger, fault rotation, device tables and verdict."""

import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

import wire

spec = importlib.util.spec_from_file_location(
    'failure_gate', Path(__file__).resolve().with_name('failure-gate.py'))
probe = importlib.util.module_from_spec(spec)
spec.loader.exec_module(probe)

BASE_MS = 1_700_000_000_000


def row(writer, series, seqs, value=None):
    return {'metric': {'__name__': probe.METRIC, 'w': str(writer), 's': str(series)},
            'timestamps': [BASE_MS + seq * probe.STEP_MS for seq in seqs],
            'values': [float(seq if value is None else value) for seq in seqs]}


def cycle(index, missing=0, **fields):
    record = {'index': index, 'fault': 'power-host',
              'ledger': {'acknowledged': 10, 'missing': missing, 'vanished': 0}}
    record.update(fields)
    return record


def passing():
    return {'planned_cycles': 2, 'cycles': [cycle(1), cycle(2)],
            'writes': {'204': 100, '-1': 40},
            'final': {'balanced': True, 'placement': [[11, 11, 10], [10, 11, 11]],
                      'ledger': {'acknowledged': 100, 'missing': 0, 'vanished': 0},
                      'pairs': probe.TABLETS},
            'shutdown_errors': []}


class PayloadTest(unittest.TestCase):
    def test_matches_the_shared_encoder_for_whole_seconds(self):
        rows = [({'__name__': 'm', 'w': '1', 's': '0'}, 1_700_000_000, 3.0),
                ({'__name__': 'm', 'w': '1', 's': '1'}, 1_700_000_000, 3.0)]
        self.assertEqual(probe.payload([(labels, seconds * 1000, value)
                                        for labels, seconds, value in rows]),
                         wire.write_payload(rows))


class LedgerTest(unittest.TestCase):
    def test_counts_every_visible_sample_per_request(self):
        rows = [row(2, 0, [0, 1, 2]), row(2, 1, [0, 2])]
        self.assertEqual(probe.visible_requests(rows, 2, BASE_MS, 2), {0: 2, 1: 1, 2: 2})

    def test_rejects_points_the_writers_never_sent(self):
        for rows in ([row(2, 0, [1], value=7)], [row(3, 0, [1])], [row(2, 5, [1])],
                     [row(2, 0, [1]), row(2, 0, [1])]):
            with self.assertRaises(RuntimeError):
                probe.visible_requests(rows, 2, BASE_MS, 2)
        shifted = row(2, 0, [1])
        shifted['timestamps'][0] += 1
        with self.assertRaises(RuntimeError):
            probe.visible_requests([shifted], 2, BASE_MS, 2)

    def test_an_acknowledged_request_needs_every_sample(self):
        visible = {(0, 0): 3, (0, 1): 2, (1, 4): 3, (1, 5): 1, (2, 9): 3}
        completed = {(0, 0): True, (0, 1): True, (1, 4): False, (1, 5): False, (1, 6): False}
        report = probe.compare(completed, visible, {}, 3)
        self.assertEqual(report['judged'], 5)
        self.assertEqual(report['acknowledged'], 2)
        self.assertEqual(report['missing'], 1)
        self.assertEqual(report['missing_examples'], [[0, 1]])
        self.assertEqual(report['unacknowledged_visible'], 1)
        self.assertEqual(report['unacknowledged_partial'], 1)
        self.assertEqual(report['vanished'], 0)

    def test_requests_still_in_flight_are_not_judged(self):
        report = probe.compare({(0, 0): True}, {(0, 0): 3, (0, 1): 3}, {}, 3)
        self.assertEqual((report['judged'], report['unacknowledged_visible']), (1, 0))

    def test_a_sample_seen_once_must_stay_visible(self):
        seen = {}
        completed = {(0, 0): False, (0, 1): False, (0, 2): True}
        first = probe.compare(completed, {(0, 0): 2, (0, 1): 1, (0, 2): 3}, seen, 3)
        self.assertEqual(first['vanished'], 0)
        later = probe.compare(completed, {(0, 0): 3, (0, 2): 3}, seen, 3)
        self.assertEqual(later['vanished'], 1)
        self.assertEqual(later['vanished_examples'], [[0, 1]])
        self.assertEqual(seen, {(0, 0): 3, (0, 1): 1, (0, 2): 3})

    def test_more_samples_than_sent_is_an_error(self):
        with self.assertRaises(RuntimeError):
            probe.compare({(0, 0): True}, {(0, 0): 4}, {}, 3)


class RotationTest(unittest.TestCase):
    def test_host_power_loss_takes_every_disk(self):
        self.assertEqual(probe.victims_for('power-host', 3, 2, [1, 2, 3]), [1, 2, 3])

    def test_single_faults_alternate_the_leader_and_each_follower(self):
        picks = [probe.victims_for('power-node', index, 2, [1, 2, 3]) for index in range(1, 7)]
        self.assertEqual(picks, [[2], [1], [2], [3], [2], [1]])

    def test_partitions_rotate_through_three_patterns(self):
        found = [probe.partition_for(index, 1, [1, 2, 3]) for index in range(1, 7)]
        self.assertEqual(found, [
            ('isolate-leader', [[1, 2], [1, 3]]),
            ('cut-leader-link', [[1, 2]]),
            ('isolate-follower', [[2, 1], [2, 3]]),
            ('isolate-leader', [[1, 2], [1, 3]]),
            ('cut-leader-link', [[1, 3]]),
            ('isolate-follower', [[3, 1], [3, 2]])])


class DevicesTest(unittest.TestCase):
    def test_tables(self):
        disks = probe.Disks(Path('/nonexistent'), [1], 64)
        disks.loop[1], disks.sectors[1] = '/dev/loop7', 131072
        self.assertEqual(disks.linear(1), '0 131072 linear /dev/loop7 0')
        self.assertEqual(disks.failing(1),
                         '0 131072 flakey /dev/loop7 0 0 86400 1 error_writes')
        self.assertEqual(disks.delaying(1, 50),
                         '0 131072 delay /dev/loop7 0 0 /dev/loop7 0 50 /dev/loop7 0 50')

    def test_a_process_enters_its_cgroup_before_it_runs(self):
        with tempfile.TemporaryDirectory() as work:
            (Path(work) / 'layout.json').write_text(json.dumps({'peer': {'1': 9301}}))
            network = probe.Network(Path(work), [1])
            wrapped = network.wrap(1, ['hourwing', '--tablet-node', '1'])
        self.assertEqual(wrapped[:3], ['sh', '-c', 'echo $$ > "$0" && exec "$@"'])
        self.assertTrue(wrapped[3].endswith('/node-1/cgroup.procs'))
        self.assertEqual(wrapped[4:], ['hourwing', '--tablet-node', '1'])


class VerdictTest(unittest.TestCase):
    def test_a_clean_run_passes(self):
        self.assertEqual(probe.failures(passing()), [])

    def test_every_failure_is_reported(self):
        result = passing()
        result['cycles'][1] = cycle(2, missing=2)
        result['cycles'].append(cycle(3, error='node 1 did not become ready'))
        result['planned_cycles'] = 4
        result['final'] = {'balanced': False, 'pairs': 'failed: divergent',
                           'ledger': {'acknowledged': 99, 'missing': 0, 'vanished': 0}}
        result['shutdown_errors'] = ['node 2 exited with status 1']
        found = probe.failures(result)
        self.assertEqual(len(found), 7, found)
        self.assertIn('cycle 2 (power-host): acknowledged or visible writes lost', found[0])
        self.assertIn('node 1 did not become ready', found[1])
        self.assertIn('3 of 4 cycles ran', found[2])

    def test_a_vanished_sample_fails_the_run(self):
        result = passing()
        result['final']['ledger']['vanished'] = 1
        self.assertEqual(len(probe.failures(result)), 1)

    def test_a_slowed_disk_must_count_slow_syncs(self):
        result = passing()
        result['cycles'][0]['sync'] = {'before': {'2': {'slow_syncs': 4}},
                                       'after': {'2': {'slow_syncs': 4}}}
        self.assertEqual(probe.failures(result),
                         ['cycle 1 (power-host): node 2 counted no slow sync on a slowed disk'])
        result['cycles'][0]['sync']['after']['2']['slow_syncs'] = 9
        self.assertEqual(probe.failures(result), [])

    def test_latency_percentiles(self):
        records = [(0.0, 0.1 * k, 204, None) for k in range(1, 101)] + [(0.0, 9.0, 503, 'x')]
        self.assertEqual(probe.latency(records, 0.0, 1.0), {'ack_p50_s': 5.1, 'ack_p99_s': 10.0})
        self.assertEqual(probe.latency(records, 1.0, 2.0), {'ack_p50_s': None, 'ack_p99_s': None})


if __name__ == '__main__':
    unittest.main()
