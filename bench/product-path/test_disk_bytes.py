"""Offline checks for the disk bytes/sample probe's file categories, windows and arithmetic."""

import importlib.util
import os
import struct
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

spec = importlib.util.spec_from_file_location(
    'disk_bytes', Path(__file__).resolve().with_name('disk-bytes.py'))
probe = importlib.util.module_from_spec(spec)
spec.loader.exec_module(probe)


def file_usage(*paths):
    stats = [path.lstat() for path in paths]
    return {'allocated': sum(s.st_blocks for s in stats) * 512,
            'apparent': sum(s.st_size for s in stats), 'files': len(stats)}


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

    def test_catalog_uses_the_same_stat_when_a_pack_rotates(self):
        with tempfile.TemporaryDirectory() as root:
            node = Path(root) / 'node'
            node.mkdir()
            pack = node / 'catalog-0000000000000001-0000000000000001.hwc'
            previous = node / 'catalog-previous.hwc'
            pack.write_bytes(b'd' * 700)
            before = file_usage(pack)
            replacement = Path(root) / 'replacement'
            replacement.write_bytes(b'n' * 10_000)
            lstat = Path.lstat

            def rotate_after_stat(path):
                stat = lstat(path)
                if path == pack and replacement.exists():
                    pack.rename(previous)
                    replacement.rename(pack)
                return stat

            with patch.object(Path, 'lstat', rotate_after_stat):
                sample = probe.hourwing_usage([node])
            self.assertEqual(pack.stat().st_size, 10_000)
            self.assertEqual(file_usage(previous), before)
            self.assertEqual(sample['hourwing']['total'], before)
            self.assertEqual(sample['hourwing']['categories'], {'catalog': before})
            self.assertEqual(sample['hourwing_catalog_breakdown'], {
                'manifest': file_usage(), 'metadata_pack': file_usage(), 'data_packs': before})

    def test_catalog_breakdown_separates_manifest_metadata_and_data_packs(self):
        with tempfile.TemporaryDirectory() as root:
            node = Path(root) / 'node-1'
            other = Path(root) / 'node-2'
            node.mkdir()
            other.mkdir()
            manifest = node / 'MANIFEST'
            header = b'HWTBMAN2' + struct.pack('<QQIIQQ', 5, 100, 1, 2, 5, 1)
            manifest.write_bytes(header + b'\x00' * 16)
            pending = node / 'MANIFEST.tmp'
            pending.write_bytes(b'p' * 972)
            meta = node / 'catalog-0000000000000005-0000000000000001.hwc'
            meta.write_bytes(b'm' * 300)
            data = node / 'catalog-0000000000000001-0000000000000001.hwc'
            data.write_bytes(b'd' * 700)
            unreferenced = other / meta.name
            unreferenced.write_bytes(b'u' * 200)
            wal = other / 'wal-0000000000000001.log'
            wal.write_bytes(b'w' * 100)
            self.assertEqual(probe.metadata_pack_name(manifest), meta.name)
            sample = probe.hourwing_usage([node, other])
            self.assertEqual(sample['hourwing_catalog_breakdown'], {
                'manifest': file_usage(manifest, pending),
                'metadata_pack': file_usage(meta),
                'data_packs': file_usage(data, unreferenced)})
            self.assertEqual(sample['hourwing']['categories'], {
                'catalog': file_usage(manifest, pending, meta, data, unreferenced),
                'wal': file_usage(wal)})
            self.assertEqual(sample['hourwing']['total'],
                             file_usage(manifest, pending, meta, data, unreferenced, wal))

    def test_crc32c_and_full_hwtbman2_per_generation_accounting(self):
        # Standard RFC 3720 Castagnoli CRC32C check value.
        self.assertEqual(probe.crc32c(b'123456789'), 0xE3069283)

        def encode_v2_manifest(generation, node_lsn, meta_ord, meta_len, data_entries):
            # data_entries: list of (tablet_id, pack_gen, pack_ord, pack_len, ref_count)
            packs = [(generation, meta_ord, meta_len, 1)]
            for _, p_gen, p_ord, p_len, p_cnt in data_entries:
                packs.append((p_gen, p_ord, p_len, p_cnt))
            body = bytearray()
            body += b'HWTBMAN2'
            body += struct.pack('<QQII', generation, node_lsn, len(data_entries), len(packs))
            body += struct.pack('<QQQQ', generation, meta_ord, 0, meta_len)
            for tid, p_gen, p_ord, p_len, _ in data_entries:
                body += struct.pack('<QQQQQ', tid, p_gen, p_ord, 0, p_len)
            for p_gen, p_ord, p_len, p_cnt in packs:
                body += struct.pack('<QQQQ', p_gen, p_ord, p_len, p_cnt)
            body += struct.pack('<I', probe.crc32c(bytes(body)))
            return bytes(body)

        with tempfile.TemporaryDirectory() as root:
            node = Path(root) / 'data-1'
            node.mkdir()
            meta = node / 'catalog-0000000000000005-0000000000000001.hwc'
            data = node / 'catalog-0000000000000001-0000000000000002.hwc'
            retired = node / 'catalog-0000000000000004-0000000000000001.hwc'
            staging = node / 'catalog-0000000000000006-0000000000000001.hwc'
            tmp_man = node / 'MANIFEST.tmp'
            meta.write_bytes(b'm' * 300)
            data.write_bytes(b'd' * 700)
            retired.write_bytes(b'r' * 280)
            staging.write_bytes(b's' * 310)
            tmp_man.write_bytes(b't' * 120)
            manifest = node / 'MANIFEST'
            manifest.write_bytes(encode_v2_manifest(5, 500, 1, 300, [(1, 1, 2, 700, 4)]))

            parsed = probe.parse_hwtbman2_manifest(manifest)
            self.assertTrue(parsed['valid'])
            self.assertEqual(parsed['generation'], 5)
            self.assertEqual(parsed['metadata_pack'], meta.name)
            self.assertEqual(set(parsed['packs'].keys()), {meta.name, data.name})

            sample = probe.hourwing_usage([node])
            gens = sample['hourwing_catalog_generations']
            self.assertIn('data-1', gens)
            rec = gens['data-1']
            self.assertTrue(rec['manifest']['valid'])
            self.assertEqual(len(rec['referenced_packs']), 2)
            self.assertTrue(all(p['len_matches_manifest'] for p in rec['referenced_packs']))
            unref_by_name = {u['filename']: u for u in rec['unreferenced_packs']}
            self.assertEqual(unref_by_name[retired.name]['relation'], 'older_than_manifest')
            self.assertEqual(unref_by_name[staging.name]['relation'], 'newer_than_manifest')
            self.assertEqual([t['filename'] for t in rec['manifest_tmp_files']], ['MANIFEST.tmp'])
            # Exact accounting closure with categories.catalog.
            cat = sample['hourwing']['categories']['catalog']
            self.assertEqual(rec['totals']['catalog_allocated'], cat['allocated'])
            self.assertEqual(rec['totals']['catalog_apparent'], cat['apparent'])
            self.assertEqual(rec['totals']['catalog_files'], cat['files'])

            # Corrupt CRC fails closed.
            bad = bytearray(manifest.read_bytes())
            bad[-1] ^= 0xFF
            manifest.write_bytes(bytes(bad))
            bad_parsed = probe.parse_hwtbman2_manifest(manifest)
            self.assertFalse(bad_parsed['valid'])
            self.assertEqual(bad_parsed['error'], 'hwtbman2_crc_mismatch')

            # Oversized root fails closed before pure-Python CRC32C work.
            self.assertEqual(probe.HWTBMAN2_MAX_ROOT_BYTES, 4_718_660)
            manifest.write_bytes(b'HWTBMAN2' + b'\x00' * (probe.HWTBMAN2_MAX_ROOT_BYTES - 7))
            with patch.object(probe, 'crc32c', side_effect=AssertionError('crc32c must not run')):
                oversized = probe.parse_hwtbman2_manifest(manifest)
            self.assertFalse(oversized['valid'])
            self.assertEqual(oversized['error'], 'hwtbman2_root_too_large')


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

    def test_fixed_series_labels_are_unique_and_deterministic(self):
        first = probe.fixed_series_labels(6443)
        second = probe.fixed_series_labels(6443)
        self.assertEqual(first, second)
        keys = {tuple(sorted(labels.items())) for labels in first}
        self.assertEqual(len(keys), 6443)
        prefixes = probe.encode_series_prefixes(first[:10])
        batches = probe.build_scrape_batches(prefixes, 1_700_000_000, 3, 4)
        self.assertEqual(len(batches), 3)

    def test_per_series_computes_rf2_and_per_copy(self):
        measured = {'categories': {'catalog': {'allocated': 644300, 'apparent': 600000, 'files': 9}}}
        out = probe.per_series(measured, 6443, 'catalog')
        self.assertEqual(out['allocated_per_series'], 100.0)
        self.assertEqual(out['allocated_per_series_per_copy'], 50.0)
        self.assertIsNone(probe.per_series(measured, 0, 'catalog'))

    def test_fixed_endpoint_deadline_covers_full_four_hours(self):
        self.assertEqual(probe.fixed_endpoint_deadline(100.0, 960, 15.0), 100.0 + 14400.0)
        self.assertIsNone(probe.fixed_endpoint_deadline(100.0, 960, 0.0))

    def test_wait_vm_quiet_fails_closed_on_timeout(self):
        clock = [0.0]

        def fake_mono():
            return clock[0]

        def fake_sleep(dt):
            clock[0] += dt

        storage = [{'http': 1}]
        with self.assertRaisesRegex(RuntimeError, 'did not settle'):
            probe.wait_vm_quiet(storage, quiet_s=30, timeout_s=10,
                                metric_fn=lambda _p, _m: 1.0,
                                sleep_fn=fake_sleep, monotonic_fn=fake_mono)

        clock[0] = 0.0
        res = probe.wait_vm_quiet(storage, quiet_s=6, timeout_s=20,
                                  metric_fn=lambda _p, _m: 0.0,
                                  sleep_fn=fake_sleep, monotonic_fn=fake_mono)
        self.assertEqual(res['active_merges'], 0.0)

    def test_post_internal_uses_post_and_checks_status(self):
        import http.server
        import threading

        seen = []

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                seen.append(('POST', self.path))
                code = 200 if self.path == '/internal/force_flush' else 500
                self.send_response(code)
                self.end_headers()
                self.wfile.write(b'ok' if code == 200 else b'err')

            def log_message(self, *_args):
                pass

        srv = http.server.HTTPServer(('127.0.0.1', 0), Handler)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            port = srv.server_address[1]
            status, _ = probe.post_internal(port, '/internal/force_flush', timeout=5)
            self.assertEqual(status, 200)
            with self.assertRaisesRegex(RuntimeError, 'returned 500'):
                probe.post_internal(port, '/internal/force_merge', timeout=5)
            self.assertEqual(seen, [('POST', '/internal/force_flush'),
                                    ('POST', '/internal/force_merge')])
        finally:
            srv.shutdown()
            srv.server_close()


if __name__ == '__main__':
    os.environ.setdefault('PYTHONDONTWRITEBYTECODE', '1')
    unittest.main()
