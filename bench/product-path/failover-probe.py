#!/usr/bin/env python3
"""Write availability while one node of a fresh loopback 3-process cluster stops and restarts.

    failover-probe.py BINARY WORK {leader|follower} DOWN_SECONDS [stop|kill]

Creates a fresh RF=2 cluster with 32 tablets in WORK and runs six writers against a node that
stays up. After 10 seconds it stops the Raft leader (`leader`) or a node that is not the leader
(`follower`): `stop` (the default) sends SIGTERM, a planned shutdown; `kill` sends SIGKILL, a
crash. It waits for the process to exit, keeps it down for DOWN_SECONDS, restarts it on its data
and keeps writing until 45 seconds after the restart. Each writer posts one sample every 20 ms.
`timeline.json` holds a summary (exit and readiness times, HTTP status counts, the first and
last failure after the signal, every distinct error with its first and last time and count, and
the restarted node's repair counters: whether it kept its history and how much it copied) and
per-0.5-second buckets of acknowledged and attempted writes; times are seconds after the signal.
The probe also checks that all acknowledged samples can be exported after the return
and the two durable copies agree on role, epoch and committed position per tablet.
`status-after.json` is the cluster status after the run.
"""
import importlib.util
import json
import struct
import subprocess
import sys
import threading
import time
from pathlib import Path

from wire import field, snappy_literal, varint

BENCH = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('online', BENCH / 'online-scale.py')
online = importlib.util.module_from_spec(spec)
spec.loader.exec_module(online)
ql = online.latency

binary, work, scenario, down_s = Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3], float(sys.argv[4])
mode = sys.argv[5] if len(sys.argv) > 5 else 'stop'
if scenario not in ('leader', 'follower') or mode not in ('stop', 'kill'):
    sys.exit(__doc__)


def payload(labels, ms, value):
    series = bytearray()
    for key, val in sorted(labels.items()):
        series += field(1, field(1, key.encode()) + field(2, val.encode()))
    series += field(2, b'\x09' + struct.pack('<d', value) + b'\x10' + varint(ms))
    return snappy_literal(bytes(field(1, bytes(series))))


def raft(port):
    status, body = ql.get(port, '/api/v1/status/cluster', timeout=3)
    return json.loads(body)['data']['raft'] if status == 200 else None


def launch_one(c, node, label):
    tls = c.work / 'tls'
    cmd = [str(c.binary), '--tablet-cluster-dir', str(c.work / f'data-{node}'),
           '--tablet-config', str(c.work / 'cluster.json'),
           '--peer-tls-dir', str(tls / f'node-{node}'),
           '--tablet-node', str(node), '--listen', f'127.0.0.1:{c.http[node]}',
           '--threads', str(c.threads)]
    log = open(c.work / f'node-{node}.{label}.log', 'ab')
    c.procs[node] = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=log, stderr=log)


if work.exists() and any(work.iterdir()):
    sys.exit(f'{work} must be empty or absent')
work.mkdir(parents=True, exist_ok=True)
ql.Cluster.create(work)
c = ql.Cluster(work, binary, 2)
c.start(True, 'boot')
info = raft(c.http[1])
leader = info['leader']
victim = leader if scenario == 'leader' else next(n for n in ql.NODES if n != leader)
target = next(n for n in ql.NODES if n != victim)

records, stop, t0 = [], threading.Event(), time.monotonic()
errors = {}
acknowledged = set()
base_ms = (int(time.time()) - 7200) * 1000


def writer(k):
    seq = 0
    while not stop.is_set():
        labels = {'__name__': 'failover_probe', 'w': str(k), 's': str(seq % 32)}
        started = time.monotonic()
        try:
            code, reply = ql.post(c.http[target], '/api/v1/write',
                                  payload(labels, base_ms + seq * 1000, float(seq)), timeout=15)
        except OSError:
            code, reply = -1, b'connection error'
        if code == 204:
            acknowledged.add((k, seq))
        else:
            msg = reply.decode(errors='replace')[:120]
            now = round(time.monotonic() - t0, 2)
            first, _, count = errors.get(msg, (now, now, 0))
            errors[msg] = (first, now, count + 1)
        records.append((started - t0, time.monotonic() - started, code))
        seq += 1
        time.sleep(0.02)


def verify_acknowledgements(port):
    code, body = ql.get(port, '/api/v1/export?match[]=failover_probe', timeout=30)
    if code != 200:
        raise RuntimeError(f'export failed with HTTP {code}')
    actual = set()
    for line in body.splitlines():
        row = json.loads(line)
        labels = row['metric']
        if len(row['timestamps']) != len(row['values']):
            raise RuntimeError('mismatched timestamps and values')
        for ms, value in zip(row['timestamps'], row['values']):
            seq, remainder = divmod(ms - base_ms, 1000)
            key = int(labels['w']), seq
            if (key in actual or remainder or value != seq or labels['s'] != str(seq % 32)
                    or labels['__name__'] != 'failover_probe'):
                raise RuntimeError(f'invalid or duplicate point {key}')
            actual.add(key)
    missing = acknowledged - actual
    if missing or not acknowledged:
        raise RuntimeError(f'{len(missing)} missing out of {len(acknowledged)} acknowledged')
    # A failed request can have taken effect if its response was lost.
    return dict(verified=len(acknowledged), unacknowledged_visible=len(actual - acknowledged))


threads = [threading.Thread(target=writer, args=(k,), daemon=True) for k in range(6)]
for th in threads:
    th.start()
time.sleep(10)
t_signal = time.monotonic() - t0
if mode == 'kill':
    c.procs[victim].kill()
else:
    c.procs[victim].terminate()
status, _ = ql.reap(c.procs[victim], timeout=60)
t_exit = time.monotonic() - t0
del c.procs[victim]
time.sleep(down_s)
t_launch = time.monotonic() - t0
launch_one(c, victim, 'restart')
t_ready = None
while time.monotonic() - t0 < t_launch + 90:
    try:
        if ql.get(c.http[victim], '/-/ready', timeout=1)[0] == 200:
            t_ready = time.monotonic() - t0
            break
    except OSError:
        pass
    time.sleep(0.05)
time.sleep(max(0.0, (t_launch + 45) - (time.monotonic() - t0)))
stop.set()
for th in threads:
    th.join()
after = raft(c.http[target])
try:
    repair = {k.removeprefix('hourwing_repair_').removesuffix('_total'): int(v)
              for k, v in ql.metrics(c.http[victim]).items() if k.startswith('hourwing_repair_')}
except (OSError, RuntimeError):
    repair = None
try:
    status_body = ql.get(c.http[target], '/api/v1/status/cluster', timeout=3)[1]
    (work / 'status-after.json').write_bytes(status_body)
    status_data = json.loads(status_body)['data']
    ledger = verify_acknowledgements(c.http[target])
    ledger['pairs'] = online.verify_replicas(c, status_data, expected=32)
    ledger['primaries'] = [node['primary_tablets'] for node in status_data['nodes']]
except Exception as error:
    ledger = {'verification_failed': str(error)}
finally:
    c.stop()

records.sort()
bucket = 0.5
series = {}
for start, _, code in records:
    b = int(start // bucket)
    ok, total = series.get(b, (0, 0))
    series[b] = (ok + (code == 204), total + 1)
fails = [(s, d, code) for s, d, code in records if code != 204 and s >= t_signal - 1]
full = [b * bucket for b, (ok, total) in sorted(series.items()) if total and ok == 0]
partial = [b * bucket for b, (ok, total) in sorted(series.items()) if total and 0 < ok < total]
codes = {}
for _, _, code in records:
    codes[str(code)] = codes.get(str(code), 0) + 1
summary = {
    'scenario': scenario, 'mode': mode, 'down_s': down_s, 'victim': victim, 'leader_before': leader,
    'term_before': info['term'], 'leader_after': after and after['leader'],
    'term_after': after and after['term'], 'victim_exit_status': status,
    't_signal': round(t_signal, 2), 't_exit': round(t_exit, 2), 't_launch': round(t_launch, 2),
    't_victim_ready': t_ready and round(t_ready, 2), 'writes': codes,
    'first_fail_after_signal': fails and round(fails[0][0] - t_signal, 2),
    'last_fail_after_signal': fails and round(fails[-1][0] + fails[-1][1] - t_signal, 2),
    'all_failing_buckets_s': len(full) * bucket, 'partly_failing_buckets_s': len(partial) * bucket,
    'all_failing_window': full and [round(full[0] - t_signal, 1), round(full[-1] + bucket - t_signal, 1)],
    'max_write_latency_s': round(max(d for _, d, _ in records), 2),
    'errors': {message: [round(first - t_signal, 2), round(last - t_signal, 2), count]
               for message, (first, last, count) in errors.items()},
    'victim_repair': repair,
    'ledger': ledger,
}
timeline = [[round(b * bucket - t_signal, 1), ok, total] for b, (ok, total) in sorted(series.items())]
(work / 'timeline.json').write_text(json.dumps({'summary': summary, 'timeline': timeline}))
print(json.dumps(summary))
if 'verification_failed' in ledger or ledger['verified'] != codes.get('204', 0):
    sys.exit(f'acknowledgement check failed: {ledger}')
