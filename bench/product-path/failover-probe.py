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
per-0.5-second buckets of acknowledged and attempted writes. Bucket times are relative to
the signal, grouped by request start on the original writer clock. [time, 0, 0] means no
new starts, possibly with requests still in flight. It counts as neither success nor refusal.
An empty partial final bucket is omitted. The probe checks ordered per-series raw history
through the primary read path. It separately compares RF=2 roles, epochs and durable/committed
watermarks on both nodes per tablet. This does not read each replica's local data.
With --retry-uncertain, retry the original failures through both ingresses after the audit.
Already-visible failures must consume no new sequence even on their first retry.
`status-after.json` is the cluster status after the run.
With --return-prefix, use a wide tenant and audit the returning process's enrollment and
backfill events against its pre-signal watermarks. See return-prefix.md for scope and limits.
"""
import argparse
import http.client
import importlib.util
import json
import struct
import subprocess
import sys
import threading
import time
from pathlib import Path

import return_prefix
from wire import field, snappy_literal, varint

WRITERS = 6
BENCH = Path(return_prefix.__file__).resolve().parent
spec = importlib.util.spec_from_file_location('online', BENCH / 'online-scale.py')
online = importlib.util.module_from_spec(spec)
spec.loader.exec_module(online)
ql = online.latency


def parse_args(argv):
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
    args = parser.parse_args(argv)
    if args.planned_gate and args.mode != 'stop':
        parser.error('--planned-gate requires a planned stop')
    return args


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


def sample_labels(k, seq):
    return {'__name__': 'failover_probe', 'w': str(k), 's': str(seq % 32)}


def sample_payload(base_ms, k, seq):
    return payload(sample_labels(k, seq), base_ms + seq * 1000, float(seq))


class WriteLog:
    """One producer per writer ID. Only the main thread reads the log after join."""

    def __init__(self):
        self.attempts = [0] * WRITERS
        self.finished = [False] * WRITERS
        self.pending = [None] * WRITERS
        self.failures = [None] * WRITERS
        self.records = []
        self.errors = {}
        self.acknowledged = set()
        self.uncertain = set()
        self.lock = threading.Lock()

    def writer(self, k, post, stop, t0):
        try:
            while not stop.is_set():
                started = time.monotonic()
                seq = self.attempts[k]
                self.pending[k] = seq
                self.attempts[k] += 1
                try:
                    code, reply = post(k, seq)
                except OSError:
                    code, reply = -1, b'connection error'
                except http.client.IncompleteRead as exc:
                    # A truncated HTTP response leaves the write outcome unknown.
                    code, reply = -1, type(exc).__name__.encode()
                with self.lock:
                    if code == 204:
                        self.acknowledged.add((k, seq))
                    else:
                        self.uncertain.add((k, seq))
                        msg = reply.decode(errors='replace')[:120]
                        now = round(time.monotonic() - t0, 2)
                        first, last, count = self.errors.get(msg, (now, now, 0))
                        self.errors[msg] = (min(first, now), max(last, now), count + 1)
                    self.records.append((started - t0, time.monotonic() - started, code))
                    self.pending[k] = None
                time.sleep(0.02)
            self.finished[k] = True
        except BaseException as exc:
            # Thread.join() does not propagate exceptions, including SystemExit.
            self.failures[k] = f'{type(exc).__name__}: {exc}'

    def check(self):
        for k, count in enumerate(self.attempts):
            if self.failures[k] or not self.finished[k] or not count or self.pending[k] is not None:
                raise RuntimeError(f'writer {k} incomplete: pending={self.pending[k]}, '
                                   f'attempts={count}, error={self.failures[k]}')
            for seq in range(count):
                key = (k, seq)
                if (key in self.acknowledged) == (key in self.uncertain):
                    raise RuntimeError(f'missing or ambiguous client outcome for {key}')
        if (len(self.records) != sum(self.attempts)
                or len(self.acknowledged) + len(self.uncertain) != len(self.records)
                or sum(count for _, _, count in self.errors.values()) != len(self.uncertain)
                or len(self.acknowledged) != sum(code == 204 for _, _, code in self.records)):
            raise RuntimeError('writer counts disagree with the original outcomes')


def unique_object(pairs):
    row = dict(pairs)
    if len(row) != len(pairs):
        raise RuntimeError('duplicate JSON field in raw export')
    return row


def verify_acknowledgements(body, base_ms, required, optional):
    """Verify the primary-path export and return the exact optional keys present."""
    seen = set()
    actual = set()
    for line in body.splitlines():
        row = json.loads(line, object_pairs_hook=unique_object)
        labels = row['metric']
        k, slot = int(labels['w']), int(labels['s'])
        if labels != sample_labels(k, slot) or (k, slot) in seen:
            raise RuntimeError(f'unexpected or duplicate raw series {labels}')
        seen.add((k, slot))
        stamps, values = row['timestamps'], row['values']
        if (not isinstance(stamps, list) or not isinstance(values, list)
                or not stamps or len(stamps) != len(values)):
            raise RuntimeError('empty or mismatched raw history')
        previous = None
        for ms, value in zip(stamps, values):
            if type(ms) is not int or (previous is not None and ms <= previous):
                raise RuntimeError(f'unordered or invalid timestamp in {labels}')
            previous = ms
            seq, remainder = divmod(ms - base_ms, 1000)
            key = k, seq
            if (remainder or seq % 32 != slot or type(value) not in (float, int)
                    or value != seq or key in actual or (key not in required and key not in optional)):
                raise RuntimeError(f'invalid or unexpected point {key}')
            actual.add(key)
    missing = required - actual
    if missing or not required:
        raise RuntimeError(f'{len(missing)} missing out of {len(required)} required points')
    return frozenset(actual - required)


class PendingPrefix(RuntimeError):
    """Only an unsettled pre-retry prefix may be sampled again."""

    def __init__(self, message, observed):
        super().__init__(message)
        self.observed = observed


def replica_cut(routes, storage):
    """Check both live local STATUS reports per tablet, not two exports via ingress."""
    copies = {}
    pending = set()
    for node, state in storage.items():
        for item in state['tablets']:
            role = item['role'].lower()
            if role not in ('primary', 'secondary'):
                continue
            tablet = item['tablet']
            key = tablet, role
            if key in copies or item['durable'] < item['committed']:
                raise RuntimeError(f'duplicate role or invalid durability on node {node}: {item}')
            if item['durable'] > item['committed']:
                pending.add(tablet)
            copies[key] = node, item['epoch'], item['committed']
    cut = {}
    for route in routes:
        tablet = route['tablet_id']
        primary, epoch, committed = copies[tablet, 'primary']
        secondary, other_epoch, other_committed = copies[tablet, 'secondary']
        if (tablet in cut or primary == secondary or primary != route['primary_node']
                or secondary != route['secondary_node'] or epoch != route['epoch'] or other_epoch != epoch
                or not route['primary_caught_up'] or not route['secondary_caught_up']
                or not route['primary_lease_valid']):
            raise RuntimeError(f'invalid replica placement, coverage or lease on tablet {tablet}')
        if committed != other_committed:
            pending.add(tablet)
        # Even an unsettled sample sets a lower bound on the next aligned pair.
        cut[tablet] = primary, secondary, epoch, max(committed, other_committed)
    if len(cut) != 32 or len(copies) != 64:
        raise RuntimeError('expected 32 distinct primary and secondary pairs')
    if pending:
        raise PendingPrefix(f'unsettled replica prefix on tablets {sorted(pending)}', cut)
    return cut


def check_progress(before, after):
    if before.keys() != after.keys() or any(
            after[t][:3] != state[:3] or after[t][3] < state[3] for t, state in before.items()):
        raise RuntimeError('replica placement changed or watermark regressed')


def original_export(read_cut, export, base_ms, acknowledged, uncertain):
    # An uncertain write may still commit while the two disks are sampled.
    # Wait only here, never around the idempotence checks after a retry.
    previous = None
    observed = frozenset()
    for attempt in range(21):
        try:
            before = read_cut()
            if previous is not None:
                check_progress(previous, before)
            previous = before
            visible = verify_acknowledgements(export(), base_ms, acknowledged, uncertain)
            if not observed <= visible:
                raise RuntimeError('previously visible points disappeared during the original audit')
            observed = visible
            after = read_cut()
            if after == before:
                return before, visible
            raise PendingPrefix('replica prefix changed during the original export', after)
        except PendingPrefix as pending:
            if previous is not None:
                check_progress(previous, pending.observed)
            previous = pending.observed
            if attempt == 20:
                raise
            time.sleep(0.1)


def audit_writes(ledger, log, base_ms, target, victim, read_cut, export, retry=None):
    """Fence the original export before classifying uncertain writes. Never retry an ACK."""
    log.check()
    acknowledged = frozenset(log.acknowledged)
    uncertain = frozenset(log.uncertain)
    before, visible = original_export(read_cut, lambda: export(target), base_ms, acknowledged, uncertain)
    ledger.update(verified=len(acknowledged), unacknowledged_visible=len(visible), pairs=len(before))
    if retry is None:
        return

    def send(node, keys):
        for key in sorted(keys):
            code, _ = retry(node, *key)
            if code != 204:
                raise RuntimeError(f'uncertain write {key} returned HTTP {code} on retry')

    def check_export(node, expected_cut):
        verify_acknowledgements(export(node), base_ms, acknowledged | uncertain, frozenset())
        if read_cut() != expected_cut:
            raise RuntimeError('replica cut changed during retry verification')

    # Phase one uses the returning ingress. LWW can hide a duplicate commit,
    # so isolate already-visible writes before allowing any watermark advance.
    if visible:
        send(victim, visible)
        if read_cut() != before:
            raise RuntimeError('first retry of already-visible writes changed the replica cut')
    first = before
    absent = uncertain - visible
    if absent:
        send(victim, absent)
        first = read_cut()
        check_progress(before, first)
    check_export(victim, first)

    send(target, uncertain)
    if read_cut() != first:
        raise RuntimeError('a repeated retry changed the durable replica set or watermark')
    check_export(target, first)
    ledger['replay'] = dict(verified=len(acknowledged | uncertain), unacknowledged_visible=0,
                            pairs=len(first), original_failures=len(uncertain), passes=2,
                            visible_before_retry=len(visible), absent_before_retry=len(absent))


def time_buckets(records, stopped_at, t_signal):
    """Count new starts until stop, including empty complete half-seconds."""
    bucket = 0.5
    series = {}
    for start, _, code in records:
        b = int(start // bucket)
        ok, total = series.get(b, (0, 0))
        series[b] = (ok + (code == 204), total + 1)
    # Include the final partial bucket only if a request actually started there.
    for index in range(int(stopped_at // bucket)):
        series.setdefault(index, (0, 0))
    full = [b * bucket for b, (ok, total) in sorted(series.items()) if total and ok == 0]
    partial = [b * bucket for b, (ok, total) in sorted(series.items()) if total and 0 < ok < total]
    empty = sum(total == 0 for _, total in series.values())
    timeline = [[round(b * bucket - t_signal, 1), ok, total] for b, (ok, total) in sorted(series.items())]
    return timeline, {
        'bucket_basis': 'request start, 0.5s from writer start, time relative to signal',
        'empty_buckets_s': empty * bucket,
        'empty_bucket_meaning': 'no new starts, in-flight requests possible, excluded from failure counts',
        'all_failing_buckets_s': len(full) * bucket, 'partly_failing_buckets_s': len(partial) * bucket,
        'all_failing_window': full and [round(full[0] - t_signal, 1), round(full[-1] + bucket - t_signal, 1)],
    }


def check_result(args, summary, records, t_exit, t_launch, status_data):
    ledger, codes = summary['ledger'], summary['writes']
    refusal_span = summary['refusal_span_s']
    if 'verification_failed' in ledger or ledger['verified'] != codes.get('204', 0):
        sys.exit(f'acknowledgement check failed: {ledger}')
    if args.planned_gate:
        if summary['victim_exit_status'] != 0 or summary['t_victim_ready'] is None or not summary['leader_after']:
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
    if args.return_prefix and summary['return_prefix']['issues']:
        sys.exit(f"return prefix check failed: {summary['return_prefix']['issues']}")


def main(argv=None):
    args = parse_args(argv)
    binary, work, scenario, down_s, mode = args.binary, args.work, args.scenario, args.down_s, args.mode
    api = online.mixed.API if args.return_prefix else '/api/v1'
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

    log = WriteLog()
    stop, t0 = threading.Event(), time.monotonic()
    base_ms = (int(time.time()) - 7200) * 1000

    def post(node, k, seq):
        return ql.post(c.http[node], api + '/write', sample_payload(base_ms, k, seq), timeout=15)

    def export(node):
        code, body = ql.get(c.http[node], api + '/export?match[]=failover_probe', timeout=30)
        if code != 200:
            raise RuntimeError(f'export failed with HTTP {code}')
        return body

    def write(k, seq):
        return post(target, k, seq)

    threads = [threading.Thread(target=log.writer, args=(k, write, stop, t0), daemon=True)
               for k in range(WRITERS)]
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
    stopped_at = time.monotonic() - t0
    for th in threads:
        th.join()
    records, errors = log.records, log.errors
    ledger = {
        'raw_history_scope': 'primary read path, exact series and ordered timestamps and values',
        'replica_scope': 'local roles, epochs and durable/committed watermarks only',
        'writer_attempts': log.attempts,
    }
    after = raft(c.http[target])
    status_data = None
    try:
        repair = {k.removeprefix('hourwing_repair_').removesuffix('_total'): int(v)
                  for k, v in ql.metrics(c.http[victim]).items() if k.startswith('hourwing_repair_')}
    except (OSError, RuntimeError):
        repair = None
    try:
        status_code, status_body = ql.get(c.http[target], '/api/v1/status/cluster', timeout=3)
        (work / 'status-after.json').write_bytes(status_body)
        if status_code != 200:
            raise RuntimeError(f'cluster status HTTP {status_code}')
        status_data = json.loads(status_body)['data']
        ledger['primaries'] = [node['primary_tablets'] for node in status_data['nodes']]
        ledger['secondaries'] = [sum(route['secondary_node'] == node for route in status_data['tablets'])
                                 for node in sorted(c.procs)]

        initial = status_data

        def read_cut():
            nonlocal initial
            data = initial if initial is not None else online.status(c)
            initial = None
            storage = {node: local_storage(c, node) for node in sorted(c.procs)}
            return replica_cut(data['tablets'], storage)

        audit_writes(ledger, log, base_ms, target, victim, read_cut, export,
                     post if args.retry_uncertain else None)
    except Exception as error:
        ledger['verification_failed'] = str(error)
    finally:
        if args.return_prefix:
            try:
                peer_repair = local_storage(c, victim)['repair']
                evidence['events'] = peer_repair['prefix_events']
                if 'baseline_error' in evidence:
                    raise RuntimeError(evidence['baseline_error'])
                if repair is None or any(peer_repair[key] != value for key, value in repair.items()):
                    raise RuntimeError('repair counters unavailable or changed during verification')
                audit = return_prefix.audit_prefix(evidence['before'], evidence['events'], repair)
                if (t_ready is None or not status_data or not all(
                        r['primary_caught_up'] and r['secondary_caught_up'] for r in status_data['tablets'])):
                    audit['issues'].append('return or coverage incomplete')
            except Exception as error:
                audit = {'issues': [f'prefix audit unavailable: {error}']}
        c.stop()

    records.sort()
    timeline, buckets = time_buckets(records, stopped_at, t_signal)
    fails = [(s, d, code) for s, d, code in records if code != 204 and s >= t_signal - 1]
    rejected = [(s, s + duration) for s, duration, code in records if code != 204]
    refusal_span = max((end for _, end in rejected), default=0) - min(
        (start for start, _ in rejected), default=0)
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
        **buckets,
        'max_write_latency_s': round(max((d for _, d, _ in records), default=0), 2),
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
    (work / 'timeline.json').write_text(json.dumps({'summary': summary, 'timeline': timeline}))
    print(json.dumps(summary))
    check_result(args, summary, records, t_exit, t_launch, status_data)


if __name__ == '__main__':
    main()
