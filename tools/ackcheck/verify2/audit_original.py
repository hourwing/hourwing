#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Audit old observer ledgers and query private copies of retained VM storage."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import signal
import struct
import sys
import uuid

import verify2 as v

OLD = v.ROOT.parent


def ledger(path):
    data = path.read_bytes()
    offset, records = 0, []
    while offset < len(data):
        if offset + 4 > len(data):
            raise ValueError('torn length')
        size, = struct.unpack_from('<I', data, offset)
        offset += 4
        if not 0 < size <= 64 * 1024 * 1024 or offset + size + 32 > len(data):
            raise ValueError('torn/oversized record')
        payload = data[offset:offset + size]
        if hashlib.sha256(payload).digest() != data[offset + size:offset + size + 32]:
            raise ValueError('ledger checksum mismatch')
        record = json.loads(payload)
        if record['seq'] != len(records) + 1 or (records and records[-1]['kind'] == 'SEAL'):
            raise ValueError('sequence/seal violation')
        records.append(record)
        offset += size + 32
    if not records or records[0]['kind'] != 'CONFIG' or records[-1]['kind'] != 'SEAL':
        raise ValueError('unsealed ledger')
    config, batches, acked = records[0]['config'], {}, set()
    for record in records[1:]:
        kind = record['kind']
        if kind == 'PREPARE':
            batch = record['batch']
            if batch['id'] in batches:
                raise ValueError('duplicate PREPARE')
            chunks = (config['series'] + config['batch_series'] - 1) // config['batch_series']
            first = batch['id'] % chunks * config['batch_series']
            step = batch['id'] // chunks * config['steps_per_batch']
            shape = {'series_first': first,
                     'series_count': min(config['batch_series'], config['series'] - first),
                     'step_first': step, 'steps': config['steps_per_batch'],
                     'start_ms': config['start_ms'] + step * config['interval_ms'],
                     'end_ms': config['start_ms'] + (step + config['steps_per_batch'] - 1) * config['interval_ms']}
            if any(batch[k] != val for k, val in shape.items()):
                raise ValueError('batch timestamp/series mapping mismatch')
            batches[batch['id']] = batch
        elif kind in ('ACK', 'FAIL'):
            batch_id = record.get('id', 0)
            if batch_id not in batches or batch_id in acked or record.get('attempt', 0) < 1:
                raise ValueError('invalid outcome')
            if kind == 'ACK':
                if not 200 <= record['status'] < 300:
                    raise ValueError('invalid ACK')
                acked.add(batch_id)
        elif kind != 'SEAL':
            raise ValueError('unexpected record')
    if config['generator'] != 'ackcheck-splitmix64-v1':
        raise ValueError('unsupported generator')
    expected, attempted = {}, {}
    for batch_id, batch in batches.items():
        for s in range(batch['series_first'], batch['series_first'] + batch['series_count']):
            metric = {'__name__': 'cdb_durability', 'run': config['run'], 'series': str(s), **config['labels']}
            for j in range(batch['steps']):
                ts = batch['start_ms'] + j * config['interval_ms']
                val = v.mix(config['seed'] ^ v.mix(s) ^ v.mix(batch['step_first'] + j + 0x12345678)) & ((1 << 40) - 1)
                k = v.key(metric, ts)
                attempted[k] = val
                if batch_id in acked:
                    expected[k] = val
    return {'config': config, 'batches': batches, 'expected': expected, 'attempted': attempted,
            'sha256': hashlib.sha256(data).hexdigest(), 'record_count': len(records)}


def inspect():
    trials = []
    for trial in range(1, 4):
        directory = OLD / f'results/fault-{trial}'
        checks = []
        for number in range(1, 21):
            path = directory / f'cycle-{number:02d}.ledger'
            observed = ledger(path)
            original = json.loads((directory / f'cycle-{number:02d}.json').read_text())
            counts = original['verification_after_restart']
            if len(observed['expected']) != counts['acked_samples'] or len(observed['expected']) != original['writer']['acked_samples']:
                raise ValueError('original ACK count inconsistent')
            times = [k[1] for k in observed['attempted']]
            checks.append({'cycle': number, 'ledger_sha256': observed['sha256'],
                'ledger_records': observed['record_count'], 'acked_samples': len(observed['expected']),
                'original_missing_acked': counts['missing_acked'], 'timestamp_min_ms': min(times),
                'timestamp_max_ms': max(times), 'last_ledger_record_is_seal': True,
                'acked_counts_match_original': True})
        trials.append({'trial': trial, 'cycles': checks,
            'acked_samples': sum(c['acked_samples'] for c in checks),
            'original_missing_acked': sum(c['original_missing_acked'] for c in checks)})
    return {'command': ['python3', 'audit_original.py', 'inspect'], 'trials': trials,
            'all_ledger_checks_passed': True,
            'total_acked_samples': sum(t['acked_samples'] for t in trials)}


def directory_hashes(directory):
    return {str(p.relative_to(directory)): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in sorted(directory.rglob('*')) if p.is_file()}


def reread(out):
    out.mkdir(parents=True)
    v.SCRATCH.mkdir(parents=True, exist_ok=True)
    scratch = v.SCRATCH / ('audit-' + uuid.uuid4().hex)
    scratch.mkdir()
    binary = v.ROOT / '.cache/victoria-metrics-prod'
    if hashlib.sha256(binary.read_bytes()).hexdigest() != v.EXPECTED_SHA256:
        raise ValueError('wrong VM binary')
    results = []
    try:
        for trial in range(1, 4):
            original_dir = OLD / f'results/fault-{trial}'
            # Read the stored command, never execute it against original data.
            original_command = json.loads((original_dir / 'invocation.json').read_text())['command']
            backend_args = json.loads(original_command[original_command.index('--backend-args') + 1])
            if len(backend_args) != 1 or not backend_args[0].startswith('-storageDataPath='):
                raise ValueError('unexpected original backend flags')
            old_data = Path(backend_args[0].split('=', 1)[1])
            if old_data.parent != Path('/private/tmp/cdb-ackcheck'):
                raise ValueError('unexpected original storage location')
            before = directory_hashes(old_data)
            data = scratch / 'data'
            shutil.copytree(old_data, data)
            vm = v.VM(binary, data, out / f'trial-{trial}-backend.log')
            result = {'command': ['python3', 'audit_original.py', 'reread', '--output', str(out)],
                      'trial': trial, 'original_data': str(old_data),
                      'original_file_sha256_before': before, 'complete': False,
                      'environment': v.environment(), 'checks': []}
            try:
                ready = vm.start()
                result['backend_command'] = vm.argv
                vm.wait_until(ready['ready_monotonic_ns'] + 2_000_000_000)
                for number in range(1, 21):
                    h = ledger(original_dir / f'cycle-{number:02d}.ledger')
                    attempted = h['attempted']
                    low, high = min(k[1] for k in attempted), max(k[1] for k in attempted)
                    check = {'cycle': number, 'ledger_sha256': h['sha256'], 'reads': []}
                    for broad in (False, True):
                        read = v.export(h['config']['run'], low, high, broad)
                        read['counts'] = v.compare(h['expected'], read['body'])
                        read['broad_without_time_bounds'] = broad
                        check['reads'].append(read)
                    old_counts = json.loads((original_dir / f'cycle-{number:02d}.json').read_text())['verification_after_restart']
                    check['matches_original'] = all(
                        all(read['counts'][field] == old_counts[field]
                            for field in ('acked_samples', 'missing_acked', 'wrong', 'extra'))
                        for read in check['reads'])
                    if not check['matches_original']:
                        raise ValueError('independent export disagrees with original result')
                    result['checks'].append(check)
                result['shutdown'] = vm.stop(signal.SIGINT)
                result['original_file_sha256_after'] = directory_hashes(old_data)
                if result['original_file_sha256_after'] != before:
                    raise ValueError('original data changed during audit')
                result['complete'] = True
            except BaseException as exc:
                result['error'] = f'{type(exc).__name__}: {exc}'
                raise
            finally:
                vm.cleanup()
                result['sampled_peak_vm_rss_kib'] = vm.peak_rss_kib
                shutil.rmtree(data)
                result['copy_deleted'] = not data.exists()
                v.save(out / f'trial-{trial}.json', result)
            results.append({'trial': trial, 'checks': len(result['checks']),
                            'all_match': all(c['matches_original'] for c in result['checks'])})
            print(json.dumps(results[-1]), flush=True)
        v.save(out / 'summary.json', {'command': sys.argv, 'trials': results})
    finally:
        scratch.rmdir()
        if not any(v.SCRATCH.iterdir()):
            v.SCRATCH.rmdir()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['inspect', 'reread'])
    parser.add_argument('--output', type=Path, default=v.ROOT / 'results/original-reread')
    args = parser.parse_args()
    if args.action == 'inspect':
        result = inspect()
        print(json.dumps(result, indent=2))
    else:
        out = args.output.resolve()
        if not out.is_relative_to(v.ROOT):
            parser.error('output must be inside verify2/')
        reread(out)


if __name__ == '__main__':
    main()
