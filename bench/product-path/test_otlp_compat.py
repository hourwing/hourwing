"""Offline checks for the OTLP compatibility probe's cases and comparison."""

import importlib.util
import json
import unittest
from pathlib import Path

spec = importlib.util.spec_from_file_location(
    'otlp_compat', Path(__file__).resolve().with_name('otlp-compat.py'))
probe = importlib.util.module_from_spec(spec)
spec.loader.exec_module(probe)


def observed(series=None, exemplars=None):
    return {'series': series or {}, 'exemplars': exemplars or []}


class CaseTests(unittest.TestCase):
    def test_cases_are_valid_otlp_json_one_second_apart(self):
        cases = probe.cases()
        names = [name for name, _, _ in cases]
        self.assertEqual(len(names), len(set(names)))
        times = [t for _, t, _ in cases]
        self.assertEqual(times, list(range(times[0], times[0] + len(cases))))
        for _, t, body in cases:
            encoded = json.loads(json.dumps(body))
            metrics = encoded['resourceMetrics'][0]['scopeMetrics'][0]['metrics']
            self.assertTrue(metrics)
            for metric in metrics:
                data = [k for k in ('gauge', 'sum', 'histogram', 'exponentialHistogram',
                                    'summary') if k in metric]
                self.assertEqual(len(data), 1, metric['name'])
                for point in metric[data[0]]['dataPoints']:
                    self.assertEqual(point['timeUnixNano'], str(t * 1_000_000_000))

    def test_expected_metadata_names_every_converted_family(self):
        families = set(probe.EXPECTED_METADATA)
        for family in ('http_server_duration_milliseconds', 'rpc_latency_seconds',
                       'gc_pause_milliseconds', 'target_info'):
            self.assertIn(family, families)
        self.assertNotIn('delta_requests_total', families)

    def test_remote_write_exemplar_is_one_snappy_series(self):
        payload = probe.remote_write_with_exemplar(1_000)
        self.assertTrue(payload)
        self.assertIn(probe.TRACE.encode(), payload)


class DiffTests(unittest.TestCase):
    def test_equal_observations_have_no_differences(self):
        a = observed({'{"__name__": "m"}': ['1.0']},
                     [{'series': {'__name__': 'm'}, 'exemplars': []}])
        self.assertEqual(probe.diff(a, json.loads(json.dumps(a))), [])

    def test_missing_series_values_and_exemplars_are_reported(self):
        a = observed({'{"__name__": "m"}': ['1.0'], '{"__name__": "n"}': ['2.0']},
                     [{'series': {'__name__': 'm'}, 'exemplars': [{'value': '1.0'}]}])
        b = observed({'{"__name__": "m"}': ['1.5']})
        differences = probe.diff(a, b)
        self.assertEqual([d.get('series') for d in differences[:2]],
                         ['{"__name__": "m"}', '{"__name__": "n"}'])
        self.assertTrue(differences[2]['exemplars'])

    def test_values_compare_numerically_and_nans_alike(self):
        self.assertEqual(probe.canonical_value('1'), probe.canonical_value('1.0'))
        self.assertEqual(probe.canonical_value('NaN'), probe.canonical_value('nan'))
        self.assertNotEqual(probe.canonical_value('1'), probe.canonical_value('1.0000001'))


if __name__ == '__main__':
    unittest.main()
