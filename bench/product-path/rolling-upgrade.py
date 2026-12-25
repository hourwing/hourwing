#!/usr/bin/env python3
"""Replace each process of a fresh loopback 3-process cluster in turn while writes continue.

    rolling-upgrade.py FROM TO WORK [--down SECONDS] [--drain SECONDS] [--balance step|final]
                       [--max-burst SECONDS] [--timeout SECONDS]

FROM and TO are hourwing binaries. Pass the same binary twice for a rolling restart.

The probe creates an RF=2 cluster with 32 tablets in WORK on FROM, spreads one tenant over 32
routes and runs six writers. Each posts one sample every 20 ms to a process in its rotation.
After ten seconds it replaces the processes one at a time, followers first and the control-plane
leader last. A step removes the process from the writers' rotation, waits --drain seconds (a load
balancer's grace period), sends SIGTERM (a planned departure), waits for the exit, keeps the
process down for --down seconds and starts TO on the same data. The process rejoins the rotation
once it is ready. The step ends when every tablet has a leased primary and a caught-up secondary
on two processes, the returning process holds a replica and, with the default `--balance step`,
primary and secondary counts are each within one across the processes. Use `--balance final`
when FROM cannot rebalance. Placement is then checked only after the last step.

Afterwards the writers stop, every acknowledged sample is exported and checked, and both durable
copies of every tablet must agree. WORK/rolling-upgrade.json records for every step:

- for the departure (removal until restart) and the return (restart until the step ends): the
  attempted and refused writes, the refusal bursts (refusals less than one second apart, from the
  first start to the last end), the longest interval without an acknowledgement, the slowest
  write and the errors;
- the leader, term, cluster version, the build each process reports and the placement;
- the returning process's repair counters and the return-prefix audit (see return-prefix.md):
  whether it kept the prefixes of its replicas and copied only the missing tail.

It also keeps 0.5-second buckets of acknowledged and attempted writes. The exit status is nonzero
when a refusal burst anywhere in the run reaches --max-burst (default one second, the planned
restart bound in ROADMAP.md), a process does not exit cleanly, a step does not end within
--timeout, the audit reports copied history or missing evidence, the final placement is uneven,
or the acknowledgement or replica check fails. All processes share one host, disk and kernel.
With --gateway a separate stateless gateway handles all writes. writes.jsonl records monotonic
and UTC nanoseconds, writer, sequence, sample timestamp, HTTP status and full base64 response body.
WORK holds generated credentials. Do not publish it.
"""
import argparse
import base64
import hashlib
import importlib.util
import json
import subprocess
import sys
import threading
import time
from pathlib import Path

from return_prefix import audit_prefix
from wire import write_payload

BENCH = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('online', BENCH / 'online-scale.py')
online = importlib.util.module_from_spec(spec)
spec.loader.exec_module(online)
ql = online.latency

API = online.mixed.API
METRIC = 'rolling_upgrade'
TABLETS = 32
WRITERS = 6
BURST_GAP_S = 1.0
BUCKET_S = 0.5


def bursts(failed, gap=BURST_GAP_S):
    """Merges refused writes, given as (start, end), into [start, end, count] bursts. A refusal
    that starts less than `gap` seconds after the current burst ends extends it."""
    merged = []
    for start, end in sorted(failed):
        if merged and start - merged[-1][1] < gap:
            merged[-1][1] = max(merged[-1][1], end)
            merged[-1][2] += 1
        else:
            merged.append([start, end, 1])
    return merged


def phase(records, low, high, origin):
    """Summarizes the writes, given as (start, end, status, error), that started in [low, high).
    Times in the result are seconds after `origin`."""
    rows = [row for row in records if low <= row[0] < high]
    found = bursts([(start, end) for start, end, code, _ in rows if code != 204])
    acks = sorted(end for _, end, code, _ in rows if code == 204 and end < high)
    edges = [low, *acks, high]
    errors = {}
    for _, _, code, error in rows:
        if code != 204:
            errors[error] = errors.get(error, 0) + 1
    return {
        'attempts': len(rows),
        'refused': sum(count for *_, count in found),
        'bursts': [[round(start - origin, 2), round(end - origin, 2), count]
                   for start, end, count in found],
        'longest_burst_s': max((end - start for start, end, _ in found), default=0.0),
        'longest_without_ack_s': round(max(b - a for a, b in zip(edges, edges[1:])), 2),
        'slowest_write_s': round(max((end - start for start, end, _, _ in rows), default=0.0), 2),
        'errors': errors,
    }


def placement(tablets, nodes):
    """Primary and secondary counts per process."""
    return [[sum(t[role + '_node'] == node for t in tablets) for node in nodes]
            for role in ('primary', 'secondary')]


def even(counts):
    return all(max(row) - min(row) <= 1 for row in counts)


def covered(data):
    """Every tablet has a leased primary and a caught-up secondary on another process, and no
    placement plan is in progress."""
    tablets = data['tablets']
    return len(tablets) == TABLETS and data['raft'].get('expansion') is None and all(
        t['primary_lease_valid'] and t['primary_caught_up'] and t['secondary_caught_up']
        and t['secondary_node'] is not None and t['primary_node'] != t['secondary_node']
        for t in tablets)


def failures(result):
    """Every reason the run does not pass the gate."""
    found = []
    for step in result['steps']:
        name = f"step {step['index']} (node {step['node']})"
        if step.get('error'):
            found.append(f"{name}: {step['error']}")
        if step.get('exit_status') != 0:
            found.append(f"{name}: exit status {step.get('exit_status')}")
        for key in ('departure', 'return'):
            longest = step.get(key, {}).get('longest_burst_s')
            if longest is None:
                found.append(f'{name}: no {key} measurement')
            elif longest >= result['max_burst_s']:
                found.append(f'{name}: {key} refusals lasted {longest} s')
        found += [f'{name}: {issue}' for issue in step.get('audit', {}).get('issues', ['no audit'])]
    if len(result['steps']) < len(result['nodes']):
        found.append('not every process was replaced')
    longest = result.get('overall', {}).get('longest_burst_s')
    if longest is None or longest >= result['max_burst_s']:
        found.append(f'refusals lasted {longest} s in the whole run')
    final = result.get('final', {})
    if final.get('error'):
        found.append(f"final: {final['error']}")
    if not final.get('even'):
        found.append(f"uneven or incomplete final placement: {final.get('placement')}")
    ledger = final.get('ledger', {})
    if ledger.get('verified') is None or ledger['verified'] != result['writes'].get('204', 0):
        found.append(f'acknowledgement check failed: {ledger}')
    if final.get('pairs') != TABLETS:
        found.append(f"replica check failed: {final.get('pairs')}")
    if result.get('gateway') and result.get('gateway_exit') != 0:
        found.append('gateway did not exit cleanly')
    if result.get('shutdown_error'):
        found.append(f"shutdown: {result['shutdown_error']}")
    return found


class Writers:
    """Six writers. Each sends one sample per request to the next process in its rotation."""

    def __init__(self, ports):
        self.ports = ports
        self.avoided = frozenset()
        self.records = []
        self.raw = []
        self.acknowledged = set()
        self.base_s = int(time.time()) - 7200
        self.origin = None
        self.stopped = threading.Event()
        self.threads = [threading.Thread(target=self.run, args=(k,), daemon=True)
                        for k in range(WRITERS)]

    def start(self):
        self.origin = time.monotonic()
        for thread in self.threads:
            thread.start()

    def stop(self):
        self.stopped.set()
        for thread in self.threads:
            if thread.is_alive():
                thread.join()

    def avoid(self, node):
        self.avoided = self.avoided | {node}

    def restore(self, node):
        self.avoided = self.avoided - {node}

    def run(self, k):
        seq = 0
        while not self.stopped.is_set():
            rotation = [node for node in sorted(self.ports) if node not in self.avoided]
            node = rotation[(k + seq) % len(rotation)]
            labels = {'__name__': METRIC, 'w': str(k), 's': str(seq % TABLETS)}
            body = write_payload([(labels, self.base_s + seq, float(seq))])
            utc_start, start_ns = time.time_ns(), time.monotonic_ns()
            started = start_ns / 1e9
            try:
                code, reply = ql.post(self.ports[node], API + '/write', body, timeout=15)
            except OSError as error:
                code, reply = -1, f'connection error: {type(error).__name__}'.encode()
            end_ns, utc_end = time.monotonic_ns(), time.time_ns()
            ended = end_ns / 1e9
            self.raw.append(dict(writer=k, seq=seq, timestamp_s=self.base_s + seq,
                                 start_ns=start_ns, end_ns=end_ns, utc_start_ns=utc_start,
                                 utc_end_ns=utc_end, status=code,
                                 body_b64=base64.b64encode(reply).decode('ascii')))
            if code == 204:
                self.acknowledged.add((k, seq))
                error = None
            else:
                error = reply.decode(errors='replace')[:120]
            self.records.append((started, ended, code, error))
            seq += 1
            time.sleep(0.02)


def describe(binary):
    try:
        out = subprocess.run([str(binary), '--version'], capture_output=True, text=True,
                             timeout=10)
        version = out.stdout.strip() if out.returncode == 0 else None
    except (OSError, subprocess.TimeoutExpired):
        version = None
    return {'sha256': hashlib.sha256(binary.read_bytes()).hexdigest(), 'version': version}


def cluster_status(cluster):
    """The cluster status from the first running process that answers."""
    error = RuntimeError('no running process')
    for node in sorted(cluster.procs):
        try:
            code, body = ql.get(cluster.http[node], '/api/v1/status/cluster', timeout=3)
        except OSError as failure:
            error = failure
            continue
        if code == 200:
            return json.loads(body)['data']
        error = RuntimeError(f'status HTTP {code} from node {node}')
    raise error


def peer(cluster, node):
    port = json.loads((cluster.work / 'layout.json').read_text())['peer'][str(node)]
    return online.peer_status(cluster.work / 'tls', node, port)


def builds(cluster):
    out = {}
    for node in sorted(cluster.procs):
        try:
            out[str(node)] = peer(cluster, node)['raft'].get('build')
        except (OSError, RuntimeError, KeyError, ValueError) as error:
            out[str(node)] = f'unavailable: {error}'
    return out


def prefix_baseline(cluster, node):
    """The committed position of each replica on `node` just before it stops. Writers keep
    running, so each is a lower bound at exit."""
    routes = {t['tablet_id']: t for t in cluster_status(cluster)['tablets']
              if node in (t['primary_node'], t['secondary_node'])}
    storage = peer(cluster, node)['storage']
    if storage['node'] != node or storage['pid'] != cluster.procs[node].pid or storage['poisoned']:
        raise RuntimeError(f'invalid storage status on node {node}')
    before = {}
    for replica in storage['tablets']:
        role = replica['role'].lower()
        if role not in ('primary', 'secondary'):
            continue
        route = routes.get(replica['tablet'])
        if (route is None or route[role + '_node'] != node or not route[role + '_caught_up']
                or replica['epoch'] != route['epoch'] or replica['committed'] > replica['durable']):
            raise RuntimeError(f"incomplete baseline on tablet {replica['tablet']}")
        before[replica['tablet']] = replica['committed']
    if before.keys() != routes.keys() or not any(before.values()):
        raise RuntimeError('missing populated replicas before the stop')
    return before


def return_audit(cluster, node, before):
    """The returning process's repair counters and the audit of its prefix events."""
    for _ in range(5):
        counters = {k.removeprefix('hourwing_repair_').removesuffix('_total'): int(v)
                    for k, v in ql.metrics(cluster.http[node]).items()
                    if k.startswith('hourwing_repair_')}
        storage = peer(cluster, node)['storage']
        if storage['pid'] != cluster.procs[node].pid:
            raise RuntimeError('the returning process changed')
        repair = storage['repair']
        if all(repair.get(key) == value for key, value in counters.items()):
            return counters, audit_prefix(before, repair['prefix_events'], counters)
        time.sleep(1)
    raise RuntimeError('repair counters kept changing')


def wait_ready(cluster, node, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if cluster.procs[node].poll() is not None:
            return None
        try:
            if ql.get(cluster.http[node], '/-/ready', timeout=1)[0] == 200:
                return time.monotonic()
        except OSError:
            pass
        time.sleep(0.05)
    return None


def wait_placement(cluster, nodes, timeout, done):
    """Polls the status until `done(data, counts)`. Returns the time, or None, and the changes."""
    changes = []
    started = time.monotonic()
    while time.monotonic() < started + timeout:
        try:
            data = cluster_status(cluster)
            counts = placement(data['tablets'], nodes)
        except (OSError, RuntimeError, KeyError, ValueError):
            time.sleep(0.25)
            continue
        if not changes or changes[-1][1] != counts:
            changes.append([time.monotonic(), counts])
        if done(data, counts):
            return time.monotonic(), changes
        time.sleep(0.25)
    return None, changes


def replace(cluster, writers, node, index, new, nodes, args):
    """One step. Returns the step record and its (removed, launched, ended, signaled) times."""
    step = {'index': index, 'node': node}
    raft = cluster_status(cluster)['raft']
    step['leader_before'], step['term_before'] = raft['leader'], raft['term']
    before, baseline_error = None, None
    for _ in range(3):
        try:
            before = prefix_baseline(cluster, node)
            break
        except (OSError, RuntimeError, KeyError, ValueError) as error:
            baseline_error = str(error)
            time.sleep(0.5)
    removed = time.monotonic()
    writers.avoid(node)
    time.sleep(args.drain)
    signaled = time.monotonic()
    cluster.procs[node].terminate()
    step['exit_status'], _ = ql.reap(cluster.procs[node], timeout=60)
    exited = time.monotonic()
    del cluster.procs[node]
    time.sleep(args.down)
    launched = time.monotonic()
    cluster.binary = new
    cluster.launch(False, f'step-{index}', nodes=[node])
    ready = wait_ready(cluster, node, 90)
    settled, changes = None, []
    if ready is None:
        step['error'] = 'not ready within 90 s'
    else:
        writers.restore(node)

        def done(data, counts):
            holds = any(node in (t['primary_node'], t['secondary_node']) for t in data['tablets'])
            return covered(data) and holds and (args.balance == 'final' or even(counts))

        settled, changes = wait_placement(cluster, nodes, args.timeout, done)
        if settled is None:
            step['error'] = f'did not settle within {args.timeout:g} s'
    ended = settled or time.monotonic()
    step.update({
        'at_s': round(signaled - writers.origin, 2),
        'exit_s': round(exited - signaled, 2),
        'launch_s': round(launched - signaled, 2),
        'ready_s': ready and round(ready - signaled, 2),
        'settled_s': settled and round(settled - signaled, 2),
        'placement_changes': [[round(at - signaled, 2), counts] for at, counts in changes],
    })
    try:
        raft = cluster_status(cluster)['raft']
        step['raft_after'] = {key: raft.get(key) for key in ('leader', 'term', 'cluster_version')}
    except (OSError, RuntimeError, KeyError, ValueError) as error:
        step['raft_after'] = f'unavailable: {error}'
    step['builds'] = builds(cluster)
    if before is None:
        step['audit'] = {'issues': [f'baseline unavailable: {baseline_error}']}
    elif ready is None:
        step['audit'] = {'issues': ['the returning process was not ready']}
    else:
        try:
            step['repair'], step['audit'] = return_audit(cluster, node, before)
        except (OSError, RuntimeError, KeyError, ValueError) as error:
            step['audit'] = {'issues': [f'audit unavailable: {error}']}
    return step, (removed, launched, ended, signaled)


def verify_acknowledgements(port, acknowledged, base_s):
    code, body = ql.get(port, API + f'/export?match[]={METRIC}', timeout=30)
    if code != 200:
        raise RuntimeError(f'export failed with HTTP {code}')
    actual = set()
    for line in body.splitlines():
        row = json.loads(line)
        labels = row['metric']
        if len(row['timestamps']) != len(row['values']):
            raise RuntimeError('mismatched timestamps and values')
        for ms, value in zip(row['timestamps'], row['values']):
            seq, remainder = divmod(ms - base_s * 1000, 1000)
            key = int(labels['w']), seq
            if (key in actual or remainder or value != seq or labels['s'] != str(seq % TABLETS)
                    or labels['__name__'] != METRIC):
                raise RuntimeError(f'invalid or duplicate point {key}')
            actual.add(key)
    missing = acknowledged - actual
    if missing or not acknowledged:
        raise RuntimeError(f'{len(missing)} missing out of {len(acknowledged)} acknowledged')
    # A refused request can still have taken effect if its response was lost.
    return {'verified': len(acknowledged), 'unacknowledged_visible': len(actual - acknowledged)}


def finish(cluster, writers, nodes, args, complete):
    final = {}
    if complete:
        settled, _ = wait_placement(cluster, nodes, args.timeout,
                                    lambda data, counts: covered(data) and even(counts))
        final['settled_after_last_step'] = settled is not None
    time.sleep(5)
    writers.stop()
    data = cluster_status(cluster)
    (cluster.work / 'status-after.json').write_text(json.dumps(data))
    final['placement'] = placement(data['tablets'], nodes)
    final['even'] = covered(data) and even(final['placement'])
    final['cluster_version'] = data['raft'].get('cluster_version')
    final['builds'] = builds(cluster)
    try:
        final['ledger'] = verify_acknowledgements(cluster.http[min(cluster.procs)],
                                                  writers.acknowledged, writers.base_s)
    except (OSError, RuntimeError, ValueError, KeyError) as error:
        final['ledger'] = {'verification_failed': str(error)}
    try:
        final['pairs'] = online.verify_replicas(cluster, data, expected=TABLETS)
    except (OSError, RuntimeError, ValueError, KeyError) as error:
        final['pairs'] = f'failed: {error}'
    return final


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('old', type=Path, metavar='FROM')
    parser.add_argument('new', type=Path, metavar='TO')
    parser.add_argument('work', type=Path, metavar='WORK')
    parser.add_argument('--gateway', action='store_true',
                        help='send writes through a separate gateway running FROM')
    parser.add_argument('--down', type=float, default=1.0,
                        help='seconds between the exit and the restart (default 1)')
    parser.add_argument('--drain', type=float, default=1.0,
                        help='seconds out of the rotation before SIGTERM (default 1)')
    parser.add_argument('--balance', choices=('step', 'final'), default='step')
    parser.add_argument('--max-burst', type=float, default=1.0,
                        help='longest allowed refusal burst in seconds (default 1)')
    parser.add_argument('--timeout', type=float, default=120.0,
                        help='seconds for a step to end (default 120)')
    parser.add_argument('--pause', type=float, default=5.0,
                        help='seconds between steps (default 5)')
    args = parser.parse_args()
    work = args.work
    if work.exists() and any(work.iterdir()):
        sys.exit(f'{work} must be empty or absent')
    work.mkdir(parents=True, exist_ok=True)
    old, new = args.old.resolve(), args.new.resolve()
    result = {'from': describe(old), 'to': describe(new), 'down_s': args.down,
              'drain_s': args.drain, 'balance': args.balance, 'max_burst_s': args.max_burst,
              'steps': []}
    ql.Cluster.create(work, route_key_shared_k={'large': TABLETS})
    cluster = ql.Cluster(work, old, 2)
    nodes = sorted(cluster.http)
    result['nodes'] = nodes
    gateway = None
    port = ql.free_ports(1)[0] if args.gateway else None
    writers = Writers({0: port} if args.gateway else cluster.http)
    result['gateway'] = args.gateway
    windows = []
    try:
        cluster.start(True, 'boot')
        settled, _ = wait_placement(cluster, nodes, 60,
                                    lambda data, counts: covered(data) and even(counts))
        if settled is None:
            raise RuntimeError('the new cluster did not settle')
        if args.gateway:
            with open(work / 'gateway.log', 'ab') as log:
                gateway = subprocess.Popen(
                    [str(old), '--role', 'gateway', '--tablet-config', str(work / 'cluster.json'),
                     '--peer-tls-dir', str(work / 'tls/gateway'), '--threads', '2',
                     '--listen', f'127.0.0.1:{port}'], stdout=log, stderr=log)
            deadline = time.monotonic() + 30
            while gateway.poll() is None and time.monotonic() < deadline:
                try:
                    if ql.get(port, '/-/ready', timeout=1)[0] == 200:
                        break
                except OSError:
                    pass
                time.sleep(0.1)
            else:
                raise RuntimeError('gateway did not become ready')
        writers.start()
        time.sleep(10)
        remaining = list(nodes)
        while remaining:
            leader = cluster_status(cluster)['raft']['leader']
            node = next((n for n in remaining if n != leader), remaining[0])
            remaining.remove(node)
            step, window = replace(cluster, writers, node, len(result['steps']) + 1, new, nodes,
                                   args)
            result['steps'].append(step)
            windows.append(window)
            if step.get('error'):
                break
            if remaining:
                time.sleep(args.pause)
        result['final'] = finish(cluster, writers, nodes, args, not remaining)
    except Exception as error:
        result['final'] = {'error': f'{type(error).__name__}: {error}'}
    finally:
        writers.stop()
        if gateway is not None and gateway.poll() is None:
            gateway.terminate()
            result['gateway_exit'], _ = ql.reap(gateway, timeout=60)
        try:
            cluster.stop()
        except (OSError, RuntimeError) as error:
            result['shutdown_error'] = str(error)

    with (work / 'writes.jsonl').open('w') as out:
        for row in sorted(writers.raw, key=lambda r: r['start_ns']):
            print(json.dumps(row), file=out)
    result['windows'] = windows
    records = sorted(writers.records)
    for step, (removed, launched, ended, signaled) in zip(result['steps'], windows):
        step['departure'] = phase(records, removed, launched, signaled)
        step['return'] = phase(records, launched, ended, signaled)
    origin = writers.origin or time.monotonic()
    if records:
        result['overall'] = phase(records, origin, max(end for _, end, _, _ in records) + 1e-6,
                                  origin)
    codes = {}
    for _, _, code, _ in records:
        codes[str(code)] = codes.get(str(code), 0) + 1
    result['writes'] = codes
    buckets = {}
    for start, _, code, _ in records:
        ok, total = buckets.get(int((start - origin) // BUCKET_S), (0, 0))
        buckets[int((start - origin) // BUCKET_S)] = (ok + (code == 204), total + 1)
    timeline = [[round(b * BUCKET_S, 1), ok, total] for b, (ok, total) in sorted(buckets.items())]
    result['failures'] = failures(result)
    (work / 'rolling-upgrade.json').write_text(
        json.dumps({'result': result, 'timeline': timeline}, indent=1))
    print(json.dumps(result))
    if result['failures']:
        sys.exit('rolling upgrade gate failed:\n  ' + '\n  '.join(result['failures']))


if __name__ == '__main__':
    main()
