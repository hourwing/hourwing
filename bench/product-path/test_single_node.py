"""Offline checks for the single-node probe's ledger, summaries and verdict."""

import importlib.util
import unittest
from pathlib import Path

spec = importlib.util.spec_from_file_location(
    'single_node', Path(__file__).resolve().with_name('single-node.py'))
probe = importlib.util.module_from_spec(spec)
spec.loader.exec_module(probe)

BASE_S = 1_000


def row(writer, slot, seqs):
    return {'metric': {'__name__': probe.METRIC, 'w': str(writer), 'slot': str(slot)},
            'timestamps': [(BASE_S + seq) * 1000 for seq in seqs],
            'values': [float(seq) for seq in seqs]}


def passing():
    return {'single': {'ledger': {'acknowledged_samples': 20, 'missing': 0},
                       'planned': {'exit_status': 0}, 'final_stop': {'exit_status': 0},
                       'status': {'replication_factor': 1}}}


class LedgerTests(unittest.TestCase):
    def test_every_acknowledged_sample_must_be_exported_once(self):
        rows = [row(0, 0, [0, 1, 2]), row(0, 1, [0, 1, 2])]
        result = probe.check_ledger(rows, [(0, 0), (0, 1)], 2, BASE_S)
        self.assertEqual(result, {'acknowledged_samples': 4, 'missing': 0,
                                  'unacknowledged_visible_requests': 1})
        result = probe.check_ledger([row(0, 0, [0, 1])], [(0, 0), (0, 1)], 2, BASE_S)
        self.assertEqual(result['missing'], 2)

    def test_duplicates_and_foreign_values_are_errors(self):
        with self.assertRaises(RuntimeError):
            probe.check_ledger([row(0, 0, [0]), row(0, 0, [0])], [(0, 0)], 1, BASE_S)
        wrong = row(0, 0, [3])
        wrong['values'] = [4.0]
        with self.assertRaises(RuntimeError):
            probe.check_ledger([wrong], [], 1, BASE_S)
        with self.assertRaises(RuntimeError):
            probe.check_ledger([row(0, 5, [0])], [], 2, BASE_S)


class SummaryTests(unittest.TestCase):
    def test_rates_and_errors_cover_requests_started_in_the_window(self):
        records = [(0.5, 0.6, 204, None), (1.0, 1.25, 204, None), (1.5, 1.75, 503, 'down'),
                   (1.6, 1.7, -1, 'connection error: ConnectionRefusedError'),
                   (3.0, 3.1, 204, None)]
        result = probe.summarize(records, 1.0, 3.0, 10)
        self.assertEqual((result['requests'], result['acknowledged'], result['refused']),
                         (3, 1, 2))
        self.assertEqual(result['samples_per_s'], 5.0)
        self.assertEqual(result['latency_ms']['p50'], 250.0)
        self.assertEqual(result['errors'],
                         {'down': 1, 'connection error: ConnectionRefusedError': 1})


class VerdictTests(unittest.TestCase):
    def test_a_clean_run_passes(self):
        self.assertEqual(probe.verdict(passing()), [])

    def test_missing_samples_unclean_stops_and_rf_fail(self):
        receipt = passing()
        receipt['single']['ledger']['missing'] = 1
        receipt['single']['planned']['exit_status'] = 1
        receipt['single']['status']['replication_factor'] = 2
        self.assertEqual(len(probe.verdict(receipt)), 3)
        receipt = passing()
        receipt['single']['ledger'] = {'verification_failed': 'export failed with HTTP 503'}
        self.assertEqual(probe.verdict(receipt), ['ledger: export failed with HTTP 503'])


if __name__ == '__main__':
    unittest.main()
