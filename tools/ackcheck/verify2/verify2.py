#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Independent, sequential VM ACK-age experiment; Python standard library only."""
import argparse
import hashlib
from http import client as http_client
import json
import math
import os
from pathlib import Path
import resource
import shutil
import signal
import socket
import statistics
import struct
import subprocess
import sys
import time
import urllib.parse
import uuid

ROOT = Path(__file__).resolve().parent
SCRATCH = Path('/private/tmp/cx-verify-ackcheck')
EXPECTED_SHA256 = 'd5bb8869bfe53a3832e7f826a2090ce6c1832afc59d1ab1b66b2d22b13d9dfc6'
DELAYS = [0.5, 2.0, 5.0, 10.0, 30.0, 60.0]
BASE = 'http://127.0.0.1:8428'
MASK = (1 << 64) - 1


def save(path, obj):
    with path.open('x') as f:
        json.dump(obj, f, indent=2, allow_nan=False)
        f.write('\n')
        f.flush()
        os.fsync(f.fileno())


def command(*args):
    p = subprocess.run(args, capture_output=True, text=True, check=False)
    return {'command': list(args), 'returncode': p.returncode,
            'stdout': p.stdout.strip(), 'stderr': p.stderr.strip()}


def environment():
    env = {'at_unix_ns': time.time_ns(), 'uptime': command('uptime'),
           'hw_ncpu': command('sysctl', '-n', 'hw.ncpu')}
    if env['hw_ncpu']['returncode'] or env['uptime']['returncode']:
        raise RuntimeError('required environment measurements unavailable')
    return env


def mix(x):
    x = (x + 0x9E3779B97F4A7C15) & MASK
    x = ((x ^ (x >> 30)) * 0xBF58476D1CE4E5B9) & MASK
    x = ((x ^ (x >> 27)) * 0x94D049BB133111EB) & MASK
    return x ^ (x >> 31)


def value(series, step):
    return mix(42 ^ mix(series) ^ mix(step + 0x12345678)) & ((1 << 40) - 1)


def varint(n):
    if n < 0:
        raise ValueError('positive varints only')
    out = bytearray()
    while n >= 128:
        out.append((n & 127) | 128)
        n >>= 7
    out.append(n)
    return bytes(out)


def blob(field, payload):
    return varint((field << 3) | 2) + varint(len(payload)) + payload


def snappy_literal(payload):
    """Valid Snappy block with one literal, deliberately no compression claims."""
    n = len(payload) - 1
    if n < 0:
        return b'\x00'
    if n < 60:
        tag = bytes([n << 2])
    else:
        size = (n.bit_length() + 7) // 8
        tag = bytes([(59 + size) << 2]) + n.to_bytes(size, 'little')
    return varint(len(payload)) + tag + payload


def labels(run, series):
    return {'__name__': 'cdb_durability', 'run': run, 'series': str(series),
            'tenant': '0', 'writer': '0'}


def key(metric, timestamp):
    return (tuple(sorted(metric.items())), timestamp)


def fixture(run, start_ms):
    """Same series/batch/sample shape and values as the previous fixture; 16 batches."""
    batches, expected = [], {}
    for batch_id in range(16):
        request = bytearray()
        for s in range((batch_id % 2) * 128, (batch_id % 2 + 1) * 128):
            metric = labels(run, s)
            ts = bytearray()
            for name, val in sorted(metric.items()):
                ts.extend(blob(1, blob(1, name.encode()) + blob(2, val.encode())))
            for step in range(batch_id // 2 * 4, batch_id // 2 * 4 + 4):
                timestamp, val = start_ms + step * 1000, value(s, step)
                sample = b'\x09' + struct.pack('<d', val) + b'\x10' + varint(timestamp)
                ts.extend(blob(2, sample))
                expected[key(metric, timestamp)] = val
            request.extend(blob(1, ts))
        batches.append(snappy_literal(bytes(request)))
    return batches, expected


def http(method, path, payload=None):
    conn = http_client.HTTPConnection('127.0.0.1', 8428, timeout=10)
    headers = {}
    if payload is not None:
        headers = {'Content-Type': 'application/x-protobuf', 'Content-Encoding': 'snappy',
                   'X-Prometheus-Remote-Write-Version': '0.1.0',
                   'User-Agent': 'hourwing-independent-verify2/1'}
    try:
        conn.request(method, path, body=payload, headers=headers)
        response = conn.getresponse()
        body = response.read(8 * 1024 * 1024 + 1)
        complete_ns = time.monotonic_ns()
        if len(body) > 8 * 1024 * 1024:
            raise RuntimeError('response exceeds bounded fixture limit')
        if response.getheader('X-VictoriaMetrics-Is-Partial-Response', '').lower() == 'true':
            raise RuntimeError('partial response')
        if response.status < 200 or response.status >= 300:
            raise RuntimeError(f'HTTP {response.status}: {body[:2048]!r}')
        return {'url': BASE + path, 'status': response.status,
                'body': body.decode(), 'completed_monotonic_ns': complete_ns}
    finally:
        conn.close()


def parse_export(body):
    if body and not body.endswith('\n'):
        raise ValueError('truncated NDJSON export')
    actual, duplicates = {}, 0
    for line in body.splitlines():
        row = json.loads(line)
        metric, timestamps, values = row['metric'], row['timestamps'], row['values']
        if not metric or not timestamps or len(timestamps) != len(values):
            raise ValueError('invalid row dimensions')
        for ts, val in zip(timestamps, values):
            if type(ts) is not int or isinstance(val, bool) or not math.isfinite(val):
                raise ValueError('nonfinite value or invalid timestamp')
            k = key(metric, ts)
            if k in actual:
                if actual[k] != val:
                    raise ValueError('conflicting duplicate')
                duplicates += 1
            actual[k] = val
    return actual, duplicates


def compare(expected, body):
    actual, duplicates = parse_export(body)
    missing = expected.keys() - actual.keys()
    wrong = [k for k in expected.keys() & actual.keys() if expected[k] != actual[k]]
    extra = actual.keys() - expected.keys()
    return {'acked_samples': len(expected), 'missing_acked': len(missing),
            'returned_samples': len(actual), 'wrong': len(wrong), 'extra': len(extra),
            'identical_duplicates': duplicates}


def seconds(ms):
    return f'{ms // 1000}.{ms % 1000:03d}'


def export(run, start_ms, end_ms, broad=False):
    params = {'match[]': f'cdb_durability{{run={json.dumps(run)}}}',
              'nocache': '1', 'deny_partial_response': '1', 'reduce_mem_usage': '1'}
    if not broad:
        params.update(start=seconds(start_ms - 1), end=seconds(end_ms + 1))
    return http('GET', '/api/v1/export?' + urllib.parse.urlencode(params))


class VM:
    def __init__(self, binary, data, log):
        self.argv = [str(binary), f'-storageDataPath={data}']
        self.logpath = log
        self.p = None
        self.peak_rss_kib = 0

    def sample_rss(self):
        if self.p is None or self.p.poll() is not None:
            return
        p = subprocess.run(['ps', '-o', 'rss=', '-p', str(self.p.pid)],
                           capture_output=True, text=True, check=False)
        if p.returncode == 0 and p.stdout.strip():
            rss = int(p.stdout.strip())
            self.peak_rss_kib = max(self.peak_rss_kib, rss)
            if rss > 1536 * 1024:
                raise RuntimeError('VM RSS exceeded 1.5 GiB safety threshold')

    def wait_until(self, deadline):
        next_sample = 0
        while (now := time.monotonic_ns()) < deadline:
            if self.p.poll() is not None:
                raise RuntimeError('VM exited unexpectedly')
            if now >= next_sample:
                self.sample_rss()
                next_sample = now + 500_000_000
            time.sleep(min(0.05, max(0, (deadline - time.monotonic_ns()) / 1e9)))

    def start(self):
        # An occupied port is an error, even if its owner is unhealthy.
        with socket.socket() as sock:
            if sock.connect_ex(('127.0.0.1', 8428)) == 0:
                raise RuntimeError('default port 8428 occupied; will not touch its owner')
        env = dict(os.environ, GOMAXPROCS='1', GOMEMLIMIT='1GiB')
        # No cgroup changes, no persistence/cache/flush flags, no inherited tuning.
        for name in ('GOGC', 'GODEBUG'):
            env.pop(name, None)
        with self.logpath.open('ab') as log:
            self.p = subprocess.Popen(self.argv, env=env, stdout=log, stderr=log)
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if self.p.poll() is not None:
                raise RuntimeError(f'VM startup failed: {self.logpath}')
            try:
                response = http('GET', '/health')
                self.sample_rss()
                return {'pid': self.p.pid, 'health': response,
                        'ready_monotonic_ns': time.monotonic_ns()}
            except (OSError, http_client.HTTPException):
                time.sleep(0.03)
        raise RuntimeError('VM readiness timeout')

    def stop(self, sig):
        if self.p is None or self.p.poll() is not None:
            raise RuntimeError('VM exited before requested signal')
        before_ns = time.monotonic_ns()
        self.p.send_signal(sig)
        after_ns = time.monotonic_ns()
        code = self.p.wait(timeout=30)
        self.p = None
        wanted = -signal.SIGKILL if sig == signal.SIGKILL else 0
        if code != wanted:
            raise RuntimeError(f'unexpected VM exit {code}, expected {wanted}')
        return {'signal': signal.Signals(sig).name, 'returncode': code,
                'sent_before_monotonic_ns': before_ns, 'sent_after_monotonic_ns': after_ns}

    def cleanup(self):
        if self.p is not None:
            if self.p.poll() is None:
                self.p.kill()
            self.p.wait()
            self.p = None


def cycle(binary, out, data, delay, number, mode):
    identity = f'{mode}-d{delay:g}-c{number:02d}'
    directory = out / identity
    directory.mkdir()
    data.mkdir()
    run = 'verify2-' + uuid.uuid4().hex
    start_ms = (time.time_ns() // 1_000_000_000 - 3600) * 1000
    batches, expected = fixture(run, start_ms)
    result = {'schema': 'verify2-cycle-v1', 'id': identity, 'mode': mode, 'cycle': number,
              'requested_delay_s': delay, 'run': run, 'start_ms': start_ms,
              'end_ms': start_ms + 31_000, 'complete': False,
              'command': ['python3', 'verify2.py', 'run', '--output', str(out)],
              'environment': environment(), 'batches': [], 'reads': [],
              'backend_environment': {'GOMAXPROCS': '1', 'GOMEMLIMIT': '1GiB'}}
    vm = VM(binary, data, directory / 'backend.log')
    result['backend_command'] = vm.argv
    try:
        result['initial_start'] = vm.start()
        result['writer_started_monotonic_ns'] = time.monotonic_ns()
        # Immutable PREPARE is durable before any HTTP request.
        save(directory / 'prepared.json', {
            'run': run, 'start_ms': start_ms, 'seed': 42, 'series': 256,
            'batch_series': 128, 'steps_per_batch': 4, 'batches': 16,
            'interval_ms': 1000, 'payload_sha256': [hashlib.sha256(p).hexdigest() for p in batches]})
        with (directory / 'acks.jsonl').open('x') as ledger:
            for i, payload in enumerate(batches):
                vm.wait_until(result['writer_started_monotonic_ns'] + i * 128_000_000)
                response = http('POST', '/api/v1/write', payload)
                ack = {'batch': i, 'samples': 512, 'status': response['status'],
                       'ack_monotonic_ns': response['completed_monotonic_ns'],
                       'ack_unix_ns': time.time_ns(), 'response_body': response['body']}
                ledger.write(json.dumps(ack) + '\n')
                ledger.flush()
                os.fsync(ledger.fileno())
                result['batches'].append(ack)
        last_ack = result['batches'][-1]['ack_monotonic_ns']
        result['last_ack_monotonic_ns'] = last_ack
        result['writer_ack_span_s'] = (last_ack - result['batches'][0]['ack_monotonic_ns']) / 1e9
        # All requests finished; no queries or flush/checkpoint calls before signal.
        vm.wait_until(last_ack + round(delay * 1e9))
        result['stop'] = vm.stop(signal.SIGKILL if mode == 'kill' else signal.SIGINT)
        stop_ns = result['stop']['sent_before_monotonic_ns']
        result['actual_ack_to_signal_s'] = (stop_ns - last_ack) / 1e9
        for ack in result['batches']:
            ack['age_at_signal_s'] = (stop_ns - ack['ack_monotonic_ns']) / 1e9
        result['restart'] = vm.start()
        for offset, broad in [(0.25, False), (2.25, False), (2.25, True)]:
            vm.wait_until(result['restart']['ready_monotonic_ns'] + round(offset * 1e9))
            read = export(run, start_ms, start_ms + 31_000, broad)
            read['broad_without_time_bounds'] = broad
            read['after_ready_s'] = (read['completed_monotonic_ns'] - result['restart']['ready_monotonic_ns']) / 1e9
            read['counts'] = compare(expected, read['body'])
            result['reads'].append(read)
        counts = result['reads'][-1]['counts']
        if any(r['counts'] != counts for r in result['reads']):
            raise RuntimeError('read timing/range changed sample counts; investigate visibility')
        if counts['wrong'] or counts['extra']:
            raise RuntimeError('incorrect/extra tuples')
        if mode == 'graceful' and counts['missing_acked']:
            raise RuntimeError('graceful control lost samples')
        # Record which request's ACKs survived, not just the total.
        actual, _ = parse_export(result['reads'][-1]['body'])
        for ack in result['batches']:
            i = ack['batch']
            batch_keys = [key(labels(run, s), start_ms + step * 1000)
                          for s in range(i % 2 * 128, (i % 2 + 1) * 128)
                          for step in range(i // 2 * 4, i // 2 * 4 + 4)]
            ack['missing_acked'] = sum(k not in actual for k in batch_keys)
        result['final_stop'] = vm.stop(signal.SIGINT)
        result['counts'] = counts
        result['complete'] = True
    except BaseException as exc:
        result['error'] = f'{type(exc).__name__}: {exc}'
        raise
    finally:
        vm.cleanup()
        result['sampled_peak_vm_rss_kib'] = vm.peak_rss_kib
        result['process_peak_python_rss_bytes'] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        result['data_disk_kib_before_cleanup'] = command('du', '-sk', str(data))
        shutil.rmtree(data)
        result['data_deleted'] = not data.exists()
        save(directory / 'run.json', result)
    print(json.dumps({k: result[k] for k in ('id', 'actual_ack_to_signal_s', 'counts',
                                             'sampled_peak_vm_rss_kib')}), flush=True)


def distribution(values):
    return {'median': statistics.median(values), 'min': min(values), 'max': max(values)}


def summarize(out):
    runs = [json.loads(p.read_text()) for p in sorted(out.glob('*/run.json'))]
    if not runs or not all(r['complete'] and r['data_deleted'] for r in runs):
        raise RuntimeError('incomplete runs')
    groups = []
    for delay in DELAYS:
        for mode in ['kill', 'graceful']:
            subset = [r for r in runs if r['requested_delay_s'] == delay and r['mode'] == mode]
            if len(subset) != (10 if mode == 'kill' else 1):
                raise RuntimeError(f'incomplete matrix {delay} {mode}: {len(subset)}')
            groups.append({'delay_s': delay, 'mode': mode, 'cycles': len(subset),
                'loss_cycles': sum(r['counts']['missing_acked'] > 0 for r in subset),
                'acked_total': sum(r['counts']['acked_samples'] for r in subset),
                'missing_total': sum(r['counts']['missing_acked'] for r in subset),
                'missing_per_cycle': distribution([r['counts']['missing_acked'] for r in subset]),
                'actual_ack_to_signal_s': distribution([r['actual_ack_to_signal_s'] for r in subset]),
                'load_1m': distribution([float(r['environment']['uptime']['stdout'].split('load averages:')[-1].split()[0]) for r in subset]),
                'hw_ncpu': sorted(set(r['environment']['hw_ncpu']['stdout'] for r in subset))})
    summary = {'command': ['python3', 'verify2.py', 'summarize', '--output', str(out)],
               'groups': groups, 'cycles': len(runs),
               'sampled_peak_vm_rss_kib': max(r['sampled_peak_vm_rss_kib'] for r in runs),
               'max_cycle_disk_kib': max(int(r['data_disk_kib_before_cleanup']['stdout'].split()[0]) for r in runs)}
    print(json.dumps(summary, indent=2))
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['run', 'summarize'])
    parser.add_argument('--binary', type=Path, default=ROOT / '.cache/victoria-metrics-prod')
    parser.add_argument('--output', type=Path, default=ROOT / 'results/matrix')
    args = parser.parse_args()
    out, binary = args.output.resolve(), args.binary.resolve()
    if not out.is_relative_to(ROOT):
        parser.error('output must be inside verify2/')
    if args.action == 'summarize':
        summarize(out)
        return
    if hashlib.sha256(binary.read_bytes()).hexdigest() != EXPECTED_SHA256:
        parser.error('VM executable differs from the original recorded binary')
    out.mkdir(parents=True)
    SCRATCH.mkdir(parents=True, exist_ok=True)
    scratch = SCRATCH / ('matrix-' + uuid.uuid4().hex)
    scratch.mkdir()
    save(out / 'invocation.json', {'command': sys.argv, 'cwd': str(Path.cwd()),
         'binary_sha256': EXPECTED_SHA256, 'version': command(str(binary), '-version'),
         'environment': environment(), 'os': command('sw_vers'),
         'filesystem': command('diskutil', 'info', str(SCRATCH)),
         'python': sys.version, 'scratch': str(scratch),
         'gomaxprocs': '1', 'gomemlimit': '1GiB',
         'design': {'delays_s': DELAYS, 'kill_cycles_per_delay': 10,
                    'graceful_controls_per_delay': 1, 'target_rate_samples_s': 4000}})
    try:
        # Controls first, then interleaved delays to reduce confounding with wall time.
        for delay in DELAYS:
            cycle(binary, out, scratch / 'data', delay, 1, 'graceful')
        for number in range(1, 11):
            for delay in DELAYS:
                cycle(binary, out, scratch / 'data', delay, number, 'kill')
        summary = summarize(out)
        save(out / 'summary.json', summary)
    finally:
        scratch.rmdir()  # Only this invocation's private scratch directory.
        if not any(SCRATCH.iterdir()):
            SCRATCH.rmdir()


if __name__ == '__main__':
    main()
