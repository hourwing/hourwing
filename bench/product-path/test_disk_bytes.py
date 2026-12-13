"""Offline checks for the disk bytes/sample probe's file categories, windows and arithmetic."""

import importlib.util
import os
import tempfile
import unittest
from pathlib import Path

spec = importlib.util.spec_from_file_location(
    'disk_bytes', Path(__file__).resolve().with_name('disk-bytes.py'))
probe = importlib.util.module_from_spec(spec)
spec.loader.exec_module(probe)


class CategoryTest(unittest.TestCase):
    def test_hourwing_files(self):
        cases = {'l1-000000000000003a.part': 'parts', 'l0-000000000000005f.part': 'parts',
                 'wal-0000000000000002.log': 'wal', 'MANIFEST': 'catalog',
                 'catalog-0000000000000016-0000000000000001.hwc': 'catalog',
                 'raft-state.json': 'control_plane', 'tablet-identity.json': 'other'}
        for name, category in cases.items():
            self.assertEqual(probe.hourwing_category(name), category, name)

    def test_victoriametrics_files(self):
        cases = {'data/indexdb/2026_12/part/items.bin': 'index',
                 'data/small/2026_12/part/values.bin': 'data',
                 'data/big/2026_12/part/timestamps.bin': 'data',
                 'cache/metricName_tsid/data.0.bin': 'cache', 'metadata/minTimestamp': 'other'}
        for name, category in cases.items():
            self.assertEqual(probe.vm_category(Path(name)), category, name)

    def test_usage_counts_allocated_and_apparent_bytes(self):
        with tempfile.TemporaryDirectory() as root:
            (Path(root) / 'node-1').mkdir()
            with open(Path(root) / 'node-1' / 'wal-0000000000000001.log', 'wb') as out:
                out.write(b'x' * 10_000)
            with open(Path(root) / 'MANIFEST', 'wb') as out:
                out.write(b'y' * 100)
            found = probe.usage([root], lambda rel, name: probe.hourwing_category(name))
        self.assertEqual(found['total']['files'], 2)
        self.assertEqual(found['total']['apparent'], 10_100)
        self.assertEqual(found['categories']['wal']['apparent'], 10_000)
        self.assertGreaterEqual(found['categories']['wal']['allocated'], 8_192)


class ArithmeticTest(unittest.TestCase):
    def test_windows_cover_the_run_and_end_at_its_end(self):
        self.assertEqual(probe.windows(0, 2000, 900), [200, 1100, 2000])
        self.assertEqual(probe.windows(0, 900, 900), [900])
        self.assertEqual(probe.windows(10, 10, 900), [10])

    def test_per_sample_divides_allocated_bytes(self):
        measured = {'total': {'allocated': 4000},
                    'categories': {'parts': {'allocated': 3000}, 'wal': {'allocated': 1000}}}
        self.assertEqual(probe.per_sample(measured, 1000),
                         {'total': 4.0, 'per_copy': 2.0,
                          'categories': {'parts': 3.0, 'wal': 1.0}})
        self.assertIsNone(probe.per_sample(measured, 0))

    def test_scrape_config_skips_empty_jobs(self):
        text = probe.scrape_config('15s', {'node': ['127.0.0.1:9100'], 'extra': []})
        self.assertIn("targets: ['127.0.0.1:9100']", text)
        self.assertNotIn('extra', text)
        self.assertTrue(text.startswith('global:\n  scrape_interval: 15s'))


if __name__ == '__main__':
    os.environ.setdefault('PYTHONDONTWRITEBYTECODE', '1')
    unittest.main()
