# SPDX-License-Identifier: Apache-2.0
import hashlib
import json
from pathlib import Path
import struct
import tempfile
import unittest
from unittest.mock import patch, MagicMock

import verify2 as v
import audit_original


def read_varint(data, pos=0):
    value, shift = 0, 0
    while True:
        b = data[pos]
        pos += 1
        value |= (b & 127) << shift
        if b < 128:
            return value, pos
        shift += 7
        if shift > 63:
            raise ValueError('bad varint')


def fields(data):
    pos = 0
    while pos < len(data):
        tag, pos = read_varint(data, pos)
        field, wire = tag >> 3, tag & 7
        if wire == 2:
            n, pos = read_varint(data, pos)
            payload, pos = data[pos:pos + n], pos + n
        elif wire == 1:
            payload, pos = struct.unpack_from('<d', data, pos)[0], pos + 8
        elif wire == 0:
            payload, pos = read_varint(data, pos)
        else:
            raise ValueError('unexpected wire type')
        yield field, payload


def decode_literal(data):
    size, pos = read_varint(data)
    if size == 0:
        return b''
    tag = data[pos]
    pos += 1
    assert tag & 3 == 0
    count = (tag >> 2) + 1
    if count > 60:
        n = count - 60
        count = int.from_bytes(data[pos:pos + n], 'little') + 1
        pos += n
    result = data[pos:pos + count]
    assert len(result) == size and pos + count == len(data)
    return result


class ProtocolTests(unittest.TestCase):
    def test_http_observes_complete_response(self):
        conn = MagicMock()
        response = conn.getresponse.return_value
        response.status = 204
        response.read.return_value = b''
        response.getheader.return_value = ''
        with patch.object(v.http_client, 'HTTPConnection', return_value=conn):
            result = v.http('POST', '/api/v1/write', b'fixture')
        self.assertEqual(result['status'], 204)
        self.assertGreater(result['completed_monotonic_ns'], 0)
        conn.close.assert_called_once()

    def test_snappy_literal_boundaries(self):
        for size in [0, 1, 59, 60, 61, 255, 256, 257, 65535, 65536, 65537]:
            with self.subTest(size=size):
                data = bytes(i % 256 for i in range(size))
                self.assertEqual(decode_literal(v.snappy_literal(data)), data)

    def test_all_protobuf_samples_round_trip(self):
        batches, expected = v.fixture('quote"newline\n', 1_793_000_000_000)
        actual = {}
        for payload in batches:
            for outer_field, ts in fields(decode_literal(payload)):
                self.assertEqual(outer_field, 1)
                metric, samples = {}, []
                for field, data in fields(ts):
                    if field == 1:
                        label = dict(fields(data))
                        metric[label[1].decode()] = label[2].decode()
                    else:
                        self.assertEqual(field, 2)
                        sample = dict(fields(data))
                        samples.append((sample[2], sample[1]))
                for timestamp, value in samples:
                    k = v.key(metric, timestamp)
                    self.assertNotIn(k, actual)
                    actual[k] = value
        self.assertEqual(len(actual), 8192)
        self.assertEqual(actual, expected)

    def test_exact_export_and_duplicate_comparison(self):
        row = {'metric': v.labels('a', 0), 'timestamps': [1000, 2000], 'values': [1, 2]}
        text = json.dumps(row) + '\n'
        expected = {v.key(row['metric'], 1000): 1, v.key(row['metric'], 2000): 2}
        counts = v.compare(expected, text + text)
        self.assertEqual(counts['missing_acked'], 0)
        self.assertEqual(counts['identical_duplicates'], 2)
        self.assertEqual(v.compare(expected, '')['missing_acked'], 2)
        row['values'] = [3, 2]
        self.assertEqual(v.compare(expected, json.dumps(row) + '\n')['wrong'], 1)
        with self.assertRaises(ValueError):
            v.parse_export(text + json.dumps(row) + '\n')

    def test_export_fail_closed(self):
        metric = v.labels('a', 0)
        cases = [json.dumps({'metric': metric, 'timestamps': [1], 'values': [1]}),
                 json.dumps({'metric': metric, 'timestamps': [1], 'values': []}) + '\n',
                 json.dumps({'metric': metric, 'timestamps': [1], 'values': [float('nan')]}) + '\n']
        for body in cases:
            with self.subTest(body=body), self.assertRaises(ValueError):
                v.parse_export(body)

    def test_timestamp_and_tuple_boundaries(self):
        self.assertEqual(v.seconds(1_793_000_000_001), '1793000000.001')
        self.assertEqual(v.seconds(999), '0.999')
        self.assertNotEqual(v.key({'a': 'b:c'}, 1), v.key({'a:b': 'c'}, 1))
        self.assertEqual(v.distribution([0, 0, 8, 8]), {'median': 4.0, 'min': 0, 'max': 8})

    def test_original_ledger_independent_read_and_corruption(self):
        timestamp = 1700000000001
        config = dict(generator='ackcheck-splitmix64-v1', run='unit', seed=42, series=2,
                      batch_series=2, steps_per_batch=1, start_ms=timestamp, interval_ms=1000,
                      labels={'tenant': 'unit'})
        batch = dict(id=0, series_first=0, series_count=2, step_first=0, steps=1,
                     start_ms=timestamp, end_ms=timestamp)
        frames = []
        for seq, record in enumerate([dict(kind='CONFIG', config=config), dict(kind='PREPARE', batch=batch),
                                      dict(kind='ACK', id=0, attempt=1, status=204), dict(kind='SEAL')], 1):
            body = json.dumps(dict(seq=seq, **record)).encode()
            frames.append(struct.pack('<I', len(body)) + body + hashlib.sha256(body).digest())
        data = b''.join(frames)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'corrupt.ledger'
            path.write_bytes(data)
            history = audit_original.ledger(path)
            expected = {v.key({'__name__': 'cdb_durability', 'run': 'unit', 'tenant': 'unit',
                               'series': str(series)}, timestamp): value
                        for series, value in enumerate((816941411374, 762739443463))}
            self.assertEqual(history['expected'], expected)
            for damaged in (data[:-1], data[:3], data[:20] + bytes([data[20] ^ 1]) + data[21:]):
                path.write_bytes(damaged)
                with self.assertRaises(ValueError):
                    audit_original.ledger(path)


if __name__ == '__main__':
    unittest.main()
