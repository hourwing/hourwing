#!/usr/bin/env python3
"""Write availability while one node of a fresh loopback 3-process cluster stops and restarts.

    failover-probe.py BINARY WORK {leader|follower} DOWN_SECONDS [stop|kill] [--return-prefix]

Creates a fresh RF=2 cluster with 32 tablets in WORK and runs six writers against a node that
stays up. After 10 seconds it stops the Raft leader (`leader`) or a node that is not the leader
(`follower`): `stop` (the default) sends SIGTERM, a planned shutdown; `kill` sends SIGKILL, a
crash. It waits for the process to exit, keeps it down for DOWN_SECONDS, restarts it on its data
and keeps writing until 45 seconds after the restart. Each writer posts one sample every 20 ms.
`timeline.json` holds a summary (exit and readiness times, HTTP status counts, the first and
last failure after the signal, every distinct error with its first and last time and count, and
the restarted node's aggregate repair counters) and
per-0.5-second buckets of acknowledged and attempted writes; times are seconds after the signal.
The probe also checks that all acknowledged samples can be exported after the return
and the two durable copies agree on role, epoch and committed position per tablet.
`status-after.json` is the cluster status after the run.
With --return-prefix, use a wide tenant and audit the returning process's enrollment and
backfill events against its pre-signal watermarks. See return-prefix.md for scope and limits.
"""
import argparse
import importlib.util
import json
import struct
import subprocess
import sys
import threading
import time
from pathlib import Path

from return_prefix import audit_prefix
from wire import field, snappy_literal, varint

BENCH = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('online', BENCH / 'online-scale.py')
online = importlib.util.module_from_spec(spec)
spec.loader.exec_module(online)
ql = online.latency

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('binary', type=Path)
parser.add_argument('work', type=Path)
parser.add_argument('scenario', choices=('leader', 'follower'))
parser.add_argument('down_s', type=float)
parser.add_argument('mode', nargs='?', choices=('stop', 'kill'), default='stop')
parser.add_argument('--return-prefix', action='store_true')
parser.add_argument('--planned-gate', action='store_true',
                    help='check a clean handoff, a sub-500ms refusal window and balanced recovery')
parser.add_argument('--retry-uncertain', action='store_true',
                    help='after auditing the original ACKs, resend failed writes through two ingresses')
args = parser.parse_args()
if args.planned_gate and args.mode != 'stop':
    parser.error('--planned-gate requires a planned stop')
binary, work, scenario, down_s, mode = args.binary, args.work, args.scenario, args.down_s, args.mode
api = online.mixed.API if args.return_prefix else '/api/v1'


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


def local_storage(cluster, node):
    port = json.loads((cluster.work / 'layout.json').read_text())['peer'][str(node)]
    storage = online.peer_status(cluster.work / 'tls', node, port)['storage']
    if storage['node'] != node or storage['pid'] != cluster.procs[node].pid or storage['poisoned']:
        raise RuntimeError(f'invalid storage status on node {node}')
    return storage


def prefix_baseline(cluster, node):
    # Writers keep running. A local committed watermark is a lower bound at exit.
    routes = online.status(cluster)['tablets']
    expected = {r['tablet_id']: r for r in routes if node in (r['primary_node'], r['secondary_node'])}
    before = {}
    for t in local_storage(cluster, node)['tablets']:
        role = t['role'].lower()
        if role not in ('primary', 'secondary'):
            continue
        route = expected[t['tablet']]
        if (route[role + '_node'] != node or not route[role + '_caught_up']
                or t['epoch'] != route['epoch'] or t['committed'] > t['durable']):
            raise RuntimeError(f'incomplete baseline on tablet {t["tablet"]}')
        before[t['tablet']] = t['committed']
    if before.keys() != expected.keys() or not any(before.values()):
        raise RuntimeError('missing populated pre-signal replicas')
    return before


if work.exists() and any(work.iterdir()):
    sys.exit(f'{work} must be empty or absent')
work.mkdir(parents=True, exist_ok=True)
ql.Cluster.create(work, route_key_shared_k={'large': 32} if args.return_prefix else None)
c = ql.Cluster(work, binary, 2)
c.start(True, 'boot')
info = raft(c.http[1])
leader = info['leader']
victim = leader if scenario == 'leader' else next(n for n in ql.NODES if n != leader)
target = next(n for n in ql.NODES if n != victim)

records, stop, t0 = [], threading.Event(), time.monotonic()
errors = {}
acknowledged = set()
uncertain = set()
base_ms = (int(time.time()) - 7200) * 1000


def sample_payload(k, seq):
    labels = {'__name__': 'failover_probe', 'w': str(k), 's': str(seq % 32)}
    return payload(labels, base_ms + seq * 1000, float(seq))


def writer(k):
    seq = 0
    while not stop.is_set():
        started = time.monotonic()
        try:
            code, reply = ql.post(c.http[target], api + '/write', sample_payload(k, seq), timeout=15)
        except OSError:
            code, reply = -1, b'connection error'
        if code == 204:
            acknowledged.add((k, seq))
        else:
            uncertain.add((k, seq))
            msg = reply.decode(errors='replace')[:120]
            now = round(time.monotonic() - t0, 2)
            first, _, count = errors.get(msg, (now, now, 0))
            errors[msg] = (first, now, count + 1)
        records.append((started - t0, time.monotonic() - started, code))
        seq += 1
        time.sleep(0.02)


def verify_acknowledgements(port, expected):
    code, body = ql.get(port, api + '/export?match[]=failover_probe', timeout=30)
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
    missing = expected - actual
    if missing or not expected or actual - (acknowledged | uncertain):
        raise RuntimeError(f'{len(missing)} missing out of {len(expected)}, '
                           f'{len(actual - (acknowledged | uncertain))} unexpected')
    # A failed request can have taken effect if its response was lost.
    return dict(verified=len(expected), unacknowledged_visible=len(actual - expected))


def replay_uncertain():
    # Keep the original refusal counts and audit intact. A retry may finish
    # an ambiguous write. The second pass must consume no new tablet sequence.
    first_cut = None
    for ingress in (victim, target):
        for key in sorted(uncertain):
            code, _ = ql.post(c.http[ingress], api + '/write', sample_payload(*key), timeout=15)
            if code != 204:
                raise RuntimeError(f'uncertain write {key} returned HTTP {code} on retry')
        result = verify_acknowledgements(c.http[ingress], acknowledged | uncertain)
        result['pairs'] = online.verify_replicas(c, online.status(c), expected=32)
        cut = {(node, item['tablet']): (item['epoch'], item['committed'])
               for node in sorted(c.procs) for item in local_storage(c, node)['tablets']
               if item['role'].lower() in ('primary', 'secondary')}
        if len(cut) != 64 or (first_cut is not None and cut != first_cut):
            raise RuntimeError('a repeated retry changed the durable replica set or watermark')
        first_cut = cut
    return dict(result, original_failures=len(uncertain), passes=2)


threads = [threading.Thread(target=writer, args=(k,), daemon=True) for k in range(6)]
for th in threads:
    th.start()
time.sleep(10)
evidence = {}
if args.return_prefix:
    try:
        evidence['before'] = prefix_baseline(c, victim)
    except Exception as error:
        evidence['baseline_error'] = str(error)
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
status_data = None
try:
    repair = {k.removeprefix('hourwing_repair_').removesuffix('_total'): int(v)
              for k, v in ql.metrics(c.http[victim]).items() if k.startswith('hourwing_repair_')}
except (OSError, RuntimeError):
    repair = None
try:
    status_body = ql.get(c.http[target], '/api/v1/status/cluster', timeout=3)[1]
    (work / 'status-after.json').write_bytes(status_body)
    status_data = json.loads(status_body)['data']
    ledger = verify_acknowledgements(c.http[target], acknowledged)
    ledger['pairs'] = online.verify_replicas(c, status_data, expected=32)
    ledger['primaries'] = [node['primary_tablets'] for node in status_data['nodes']]
    ledger['secondaries'] = [sum(route['secondary_node'] == node for route in status_data['tablets'])
                             for node in sorted(c.procs)]
    if args.retry_uncertain:
        ledger['replay'] = replay_uncertain()
except Exception as error:
    ledger = {'verification_failed': str(error)}
finally:
    if args.return_prefix:
        try:
            peer_repair = local_storage(c, victim)['repair']
            evidence['events'] = peer_repair['prefix_events']
            if 'baseline_error' in evidence:
                raise RuntimeError(evidence['baseline_error'])
            if repair is None or any(peer_repair[key] != value for key, value in repair.items()):
                raise RuntimeError('repair counters unavailable or changed during verification')
            audit = audit_prefix(evidence['before'], evidence['events'], repair)
            if (t_ready is None or not status_data or not all(
                    r['primary_caught_up'] and r['secondary_caught_up'] for r in status_data['tablets'])):
                audit['issues'].append('return or coverage incomplete')
        except Exception as error:
            audit = {'issues': [f'prefix audit unavailable: {error}']}
    c.stop()

records.sort()
bucket = 0.5
series = {}
for start, _, code in records:
    b = int(start // bucket)
    ok, total = series.get(b, (0, 0))
    series[b] = (ok + (code == 204), total + 1)
fails = [(s, d, code) for s, d, code in records if code != 204 and s >= t_signal - 1]
rejected = [(s, s + duration) for s, duration, code in records if code != 204]
refusal_span = max((end for _, end in rejected), default=0) - min(
    (start for start, _ in rejected), default=0)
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
    'refusal_span_s': refusal_span,
    'errors': {message: [round(first - t_signal, 2), round(last - t_signal, 2), count]
               for message, (first, last, count) in errors.items()},
    'victim_repair': repair,
    'ledger': ledger,
}
if args.return_prefix:
    if 'verification_failed' in ledger or ledger['verified'] != codes.get('204', 0):
        audit['issues'].append('acknowledgement or replica verification failed')
    summary['return_prefix'] = audit
    evidence.update(victim=victim, metrics=repair, audit=audit, ledger=ledger, http_204=codes.get('204', 0))
    (work / 'return-prefix.json').write_text(json.dumps(evidence, indent=2))
timeline = [[round(b * bucket - t_signal, 1), ok, total] for b, (ok, total) in sorted(series.items())]
(work / 'timeline.json').write_text(json.dumps({'summary': summary, 'timeline': timeline}))
print(json.dumps(summary))
if 'verification_failed' in ledger or ledger['verified'] != codes.get('204', 0):
    sys.exit(f'acknowledgement check failed: {ledger}')
if args.planned_gate:
    if status != 0 or t_ready is None or not after or not after['leader']:
        sys.exit('did not complete a clean handoff and restart')
    if not any(code == 204 and start >= t_exit and start + elapsed <= t_launch
               for start, elapsed, code in records):
        sys.exit('no confirmed write during downtime')
    if refusal_span >= 0.5 or set(codes) - {'204', '503'}:
        sys.exit(f'planned handoff write failures: {codes}, span {refusal_span:.6f}s')
    if (status_data['raft']['expansion'] is not None
            or not all(route['primary_caught_up'] and route['secondary_caught_up']
                       for route in status_data['tablets'])
            or any(len(row) != 3 or sum(row) != 32 or max(row) - min(row) > 1
                   for row in (ledger['primaries'], ledger['secondaries']))):
        sys.exit(f'planned handoff did not restore placement: {ledger}')
if args.return_prefix and audit['issues']:
    sys.exit(f'return prefix check failed: {audit["issues"]}')
