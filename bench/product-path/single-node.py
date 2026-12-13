#!/usr/bin/env python3
"""Single-node mode under continuous writes: crashes, a planned restart and an RF=2 comparison.

    single-node.py BINARY WORK [--seconds 30] [--kills 3] [--writers 6] [--batch 10]
                   [--interval-ms 20] [--threads N] [--timeout 60] [--compare]

The probe starts `BINARY start --single-node` in WORK/single and runs --writers threads. Each
request carries --batch new samples, one per series slot of its writer, at the next timestamp of
that writer. A writer sleeps --interval-ms between requests; 0 is a closed loop. Every
acknowledged request goes into a ledger.

1. steady: --seconds of writes. Records requests and samples attempted and acknowledged, the
   acknowledged samples per second, request latency percentiles, CPU seconds and peak RSS.
2. kills: --kills times, sends SIGKILL at a random moment one to three seconds into a window of
   writes, restarts the process on the same directory at once and records the times from the
   restart to `/-/ready` and to the next acknowledged write, and the refused writes from the kill
   to that write.
3. planned: sends SIGTERM, records how long the process takes to exit, restarts it and records
   the same times.
4. ledger: stops the writers, exports the probe's series and checks that every acknowledged
   sample is present exactly once with its value. Samples of refused requests may be visible as
   well: a request can take effect even though its process died before it replied.

With --compare, the steady phase also runs against `BINARY start` in WORK/cluster, with the same
tablet count: three storage processes keeping two replicas and a gateway, all on this host.
Resource figures then cover the supervisor and every process below it. CPU and RSS come from
/proc and are reported on Linux only.

WORK/single-node.json holds the receipts. The exit status is nonzero when an acknowledged sample
is missing, the export fails, the process does not exit cleanly on SIGTERM, or a restart does
not acknowledge a write within --timeout seconds. WORK holds generated credentials. Do not
publish it.
"""
import argparse
import hashlib
import http.client
import json
import os
import platform
import random
import signal
import socket
import subprocess
import threading
import time
from pathlib import Path

from wire import write_payload

METRIC = 'single_node_probe'
API = '/api/v1'


def free_ports(count):
    socks = [socket.socket() for _ in range(count)]
    try:
        for sock in socks:
            sock.bind(('127.0.0.1', 0))
        return [sock.getsockname()[1] for sock in socks]
    finally:
        for sock in socks:
            sock.close()


def call(port, method, path, body=None, timeout=10):
    conn = http.client.HTTPConnection('127.0.0.1', port, timeout=timeout)
    try:
        headers = {}
        if body is not None:
            headers = {'Content-Encoding': 'snappy', 'Content-Type': 'application/x-protobuf'}
        conn.request(method, path, body, headers)
        reply = conn.getresponse()
        return reply.status, reply.read()
    finally:
        conn.close()


def percentile(values, fraction):
    if not values:
        return None
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(fraction * len(ordered)))]


def summarize(records, low, high, batch):
    """Requests that started in [low, high): counts, rate and latency of the acknowledged ones."""
    inside = [r for r in records if low <= r[0] < high]
    acked = [r for r in inside if r[2] == 204]
    latencies = [r[1] - r[0] for r in acked]
    errors = {}
    for record in inside:
        if record[2] != 204:
            errors[record[3]] = errors.get(record[3], 0) + 1
    span = max(high - low, 1e-9)
    return {
        'requests': len(inside),
        'acknowledged': len(acked),
        'refused': len(inside) - len(acked),
        'samples_per_s': round(len(acked) * batch / span, 1),
        'latency_ms': {name: round(value * 1000, 2) if value is not None else None
                       for name, value in (('p50', percentile(latencies, 0.50)),
                                           ('p99', percentile(latencies, 0.99)),
                                           ('max', max(latencies, default=None)))},
        'errors': errors,
    }


def check_ledger(rows, acknowledged, batch, base_s):
    """Checks exported rows against the acknowledged (writer, request) pairs."""
    seen = set()
    for row in rows:
        labels = row['metric']
        if labels.get('__name__') != METRIC or len(row['timestamps']) != len(row['values']):
            raise RuntimeError(f'unexpected row {labels}')
        writer, slot = int(labels['w']), int(labels['slot'])
        for ms, value in zip(row['timestamps'], row['values']):
            seq, remainder = divmod(ms - base_s * 1000, 1000)
            key = (writer, slot, seq)
            if remainder or value != seq or key in seen or not 0 <= slot < batch:
                raise RuntimeError(f'invalid or duplicate point {key}')
            seen.add(key)
    missing = sum(1 for writer, seq in acknowledged for slot in range(batch)
                  if (writer, slot, seq) not in seen)
    requests = {(writer, seq) for writer, _, seq in seen}
    return {'acknowledged_samples': len(acknowledged) * batch, 'missing': missing,
            'unacknowledged_visible_requests': len(requests - set(acknowledged))}


def process_tree(root):
    """The PIDs of `root` and its descendants, from /proc. Linux only."""
    parents = {}
    for entry in Path('/proc').iterdir():
        if entry.name.isdigit():
            try:
                fields = (entry / 'stat').read_text().rsplit(')', 1)[1].split()
            except (OSError, IndexError):
                continue
            parents.setdefault(int(fields[1]), []).append(int(entry.name))
    tree, stack = [], [root]
    while stack:
        pid = stack.pop()
        tree.append(pid)
        stack.extend(parents.get(pid, []))
    return tree


def usage(root):
    """RSS bytes and CPU seconds of a process tree, or None off Linux."""
    if not Path('/proc/self/stat').exists():
        return None
    tick = os.sysconf('SC_CLK_TCK')
    rss, cpu = 0, 0.0
    for pid in process_tree(root):
        try:
            fields = Path(f'/proc/{pid}/stat').read_text().rsplit(')', 1)[1].split()
            status = Path(f'/proc/{pid}/status').read_text()
        except (OSError, IndexError):
            continue
        cpu += (int(fields[11]) + int(fields[12])) / tick
        for line in status.splitlines():
            if line.startswith('VmRSS:'):
                rss += int(line.split()[1]) * 1024
    return {'rss_bytes': rss, 'cpu_s': round(cpu, 2)}


def tree_bytes(path):
    total = 0
    for root, _, files in os.walk(path):
        for name in files:
            try:
                total += os.lstat(os.path.join(root, name)).st_blocks * 512
            except OSError:
                pass
    return total


class Server:
    """One `hourwing start` invocation on a fixed directory and client port."""

    def __init__(self, binary, work, args, port):
        self.binary, self.work, self.args, self.port = binary, work, args, port
        self.proc = None
        work.mkdir(parents=True, exist_ok=True)
        self.log = work / 'server.log'

    def start(self):
        with self.log.open('ab') as log:
            self.proc = subprocess.Popen([str(self.binary), *self.args], cwd=self.work,
                                         stdout=log, stderr=subprocess.STDOUT)
        return time.monotonic()

    def tail(self):
        return self.log.read_text(errors='replace')[-800:]

    def wait_ready(self, timeout):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(f'exited with {self.proc.returncode}: {self.tail()}')
            try:
                if call(self.port, 'GET', '/-/ready', timeout=2)[0] == 200:
                    return time.monotonic()
            except OSError:
                pass
            time.sleep(0.01)
        raise RuntimeError(f'not ready after {timeout} s: {self.tail()}')

    def stop(self, sig, timeout):
        sent = time.monotonic()
        self.proc.send_signal(sig)
        code = self.proc.wait(timeout)
        return code, time.monotonic() - sent


class Writers:
    def __init__(self, port, count, batch, interval_s):
        self.port, self.batch, self.interval_s = port, batch, interval_s
        self.base_s = int(time.time()) - 3600
        self.records = []
        self.acknowledged = []
        self.lock = threading.Lock()
        self.stopped = threading.Event()
        self.threads = [threading.Thread(target=self.run, args=(w,), daemon=True)
                        for w in range(count)]

    def start(self):
        for thread in self.threads:
            thread.start()

    def stop(self):
        self.stopped.set()
        for thread in self.threads:
            thread.join()

    def run(self, writer):
        seq = 0
        while not self.stopped.is_set():
            rows = [({'__name__': METRIC, 'w': str(writer), 'slot': str(slot)},
                     self.base_s + seq, float(seq)) for slot in range(self.batch)]
            started = time.monotonic()
            try:
                code, reply = call(self.port, 'POST', API + '/write', write_payload(rows),
                                   timeout=15)
                error = None if code == 204 else reply.decode(errors='replace')[:100]
            except OSError as failure:
                code, error = -1, f'connection error: {type(failure).__name__}'
            ended = time.monotonic()
            with self.lock:
                self.records.append((started, ended, code, error))
                if code == 204:
                    self.acknowledged.append((writer, seq))
            seq += 1
            if self.interval_s:
                time.sleep(self.interval_s)

    def first_ack_after(self, moment, timeout):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with self.lock:
                acks = [r[1] for r in self.records if r[2] == 204 and r[0] >= moment]
            if acks:
                return min(acks)
            time.sleep(0.01)
        return None

    def refused_between(self, low, high):
        """Refused requests that started in [low, high), counted by error."""
        errors = {}
        with self.lock:
            for record in self.records:
                if low <= record[0] < high and record[2] != 204:
                    errors[record[3]] = errors.get(record[3], 0) + 1
        return errors


def steady(server, writers, seconds, batch):
    begin_usage = usage(server.proc.pid)
    low = time.monotonic()
    peak = begin_usage['rss_bytes'] if begin_usage else None
    while time.monotonic() < low + seconds:
        time.sleep(0.5)
        sample = usage(server.proc.pid)
        if sample:
            peak = max(peak, sample['rss_bytes'])
    high = time.monotonic()
    end_usage = usage(server.proc.pid)
    result = summarize(writers.records, low, high, batch)
    result['seconds'] = round(high - low, 2)
    if begin_usage and end_usage:
        result['cpu_s'] = round(end_usage['cpu_s'] - begin_usage['cpu_s'], 2)
        result['peak_rss_bytes'] = peak
    return result


def restart(server, writers, sig, timeout):
    """Stops the server with `sig`, starts it again and times its return."""
    code, exit_s = server.stop(sig, timeout)
    stopped = time.monotonic() - exit_s
    launched = server.start()
    ready = server.wait_ready(timeout)
    acked = writers.first_ack_after(launched, timeout)
    if acked is None:
        raise RuntimeError(f'no acknowledged write {timeout} s after the restart')
    errors = writers.refused_between(stopped, acked)
    return {
        'exit_status': code,
        'exit_s': round(exit_s, 3),
        'restart_to_ready_s': round(ready - launched, 3),
        'restart_to_first_ack_s': round(acked - launched, 3),
        'signal_to_first_ack_s': round(acked - stopped, 3),
        'refused': sum(errors.values()),
        'errors': errors,
    }


def run_single(args, work):
    port, peer = free_ports(2)
    server = Server(args.binary, work / 'single',
                    ['start', '--single-node', '--dir', 'data', '--listen', f'127.0.0.1:{port}',
                     '--peer', f'127.0.0.1:{peer}', '--threads', str(args.threads),
                     '--tablet-count', str(args.tablets)], port)
    server.start()
    server.wait_ready(args.timeout)
    writers = Writers(port, args.writers, args.batch, args.interval_ms / 1000)
    writers.start()
    result = {'steady': steady(server, writers, args.seconds, args.batch), 'kills': []}
    try:
        for _ in range(args.kills):
            time.sleep(1 + 2 * random.random())
            result['kills'].append(restart(server, writers, signal.SIGKILL, args.timeout))
        time.sleep(2)
        result['planned'] = restart(server, writers, signal.SIGTERM, args.timeout)
        time.sleep(2)
    finally:
        writers.stop()
    try:
        code, body = call(port, 'GET', API + f'/export?match[]={METRIC}', timeout=60)
        if code != 200:
            raise RuntimeError(f'export failed with HTTP {code}')
        rows = [json.loads(line) for line in body.splitlines() if line.strip()]
        result['ledger'] = check_ledger(rows, writers.acknowledged, args.batch, writers.base_s)
    except (OSError, RuntimeError, ValueError, KeyError) as error:
        result['ledger'] = {'verification_failed': str(error)}
    code, body = call(port, 'GET', API + '/status/cluster')
    data = json.loads(body)['data'] if code == 200 else {}
    result['status'] = {key: data.get(key) for key in ('replication_factor', 'durability')}
    result['status']['tablets'] = len(data.get('tablets', []))
    result['final_stop'] = dict(zip(('exit_status', 'exit_s'),
                                    server.stop(signal.SIGTERM, args.timeout)))
    result['data_bytes'] = tree_bytes(work / 'single' / 'data' / 'state' / 'node-1')
    return result


def run_cluster(args, work):
    port, peer = free_ports(2)
    server = Server(args.binary, work / 'cluster',
                    ['start', '--dir', 'hourwing-data', '--listen', f'127.0.0.1:{port}',
                     '--peer', f'127.0.0.1:{peer}', '--tablet-count', str(args.tablets)], port)
    server.start()
    server.wait_ready(args.timeout)
    writers = Writers(port, args.writers, args.batch, args.interval_ms / 1000)
    writers.start()
    try:
        result = {'steady': steady(server, writers, args.seconds, args.batch)}
    finally:
        writers.stop()
    result['final_stop'] = dict(zip(('exit_status', 'exit_s'),
                                    server.stop(signal.SIGTERM, args.timeout)))
    result['data_bytes'] = tree_bytes(work / 'cluster' / 'hourwing-data' / 'state')
    return result


def verdict(receipt):
    found = []
    single = receipt['single']
    ledger = single.get('ledger', {})
    if 'verification_failed' in ledger:
        found.append(f"ledger: {ledger['verification_failed']}")
    elif ledger.get('missing') or not ledger.get('acknowledged_samples'):
        found.append(f"ledger: {ledger.get('missing')} acknowledged samples missing")
    for name in ('planned', 'final_stop'):
        if single.get(name, {}).get('exit_status') != 0:
            found.append(f"{name}: SIGTERM exit status {single.get(name, {}).get('exit_status')}")
    if single.get('status', {}).get('replication_factor') != 1:
        found.append('status does not report one replica')
    return found


def describe(binary):
    out = subprocess.run([str(binary), '--version'], capture_output=True, text=True, timeout=10)
    try:
        kind = subprocess.run(['file', '-b', str(binary)], capture_output=True, text=True,
                              timeout=10).stdout.strip() or None
    except OSError:
        kind = None
    return {'version': out.stdout.strip(),
            'file': kind,
            'sha256_prefix': hashlib.sha256(Path(binary).read_bytes()).hexdigest()[:8]}


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('binary', type=Path)
    parser.add_argument('work', type=Path)
    parser.add_argument('--seconds', type=float, default=30)
    parser.add_argument('--kills', type=int, default=3)
    parser.add_argument('--writers', type=int, default=6)
    parser.add_argument('--batch', type=int, default=10)
    parser.add_argument('--interval-ms', type=float, default=20)
    parser.add_argument('--threads', type=int, default=os.cpu_count() or 4)
    parser.add_argument('--tablets', type=int, default=8)
    parser.add_argument('--timeout', type=float, default=60)
    parser.add_argument('--compare', action='store_true')
    args = parser.parse_args()
    args.binary = args.binary.resolve()
    args.work.mkdir(parents=True, exist_ok=True)
    if any(args.work.iterdir()):
        parser.error(f'{args.work} must be empty')
    work = args.work.resolve()
    receipt = {
        'build': describe(args.binary),
        'host': {'system': platform.system(), 'release': platform.release(),
                 'cpus': os.cpu_count()},
        'settings': {key: value for key, value in vars(args).items()
                     if key not in ('binary', 'work')},
    }
    receipt['single'] = run_single(args, work)
    if args.compare:
        receipt['cluster'] = run_cluster(args, work)
    receipt['issues'] = verdict(receipt)
    (work / 'single-node.json').write_text(json.dumps(receipt, indent=2))
    print(json.dumps(receipt, indent=2))
    raise SystemExit(1 if receipt['issues'] else 0)


if __name__ == '__main__':
    main()
