#!/usr/bin/env python3
"""Revoke a gateway's and then a storage node's peer certificate while writes continue.

    revocation-probe.py HOURWING WORK [--apply-timeout SECONDS] [--timeout SECONDS]

The probe creates an RF=2 cluster of three storage processes with 32 tablets and one gateway on
loopback in WORK. Six writers each post one sample every 20 ms to the next ingress in their
rotation: the gateway and the two storage processes that keep their certificates. Then:

1. Gateway: `hourwing cert --revoke gateway` while the gateway runs. The probe records when each
   storage process applied the new crl.pem, when the gateway's writes stopped succeeding, and the
   writes through the storage processes meanwhile. It then issues a replacement identity with
   `hourwing cert`, restarts the gateway with it and records when its writes succeed again.
2. Storage node: `hourwing cert --revoke node-N` for a follower N that no writer uses. The other
   processes close their connections with N and refuse new ones, which cuts N off as a network
   partition would, and N's tablets fail over. Once every tablet has a leased primary and a
   secondary on the other processes (an interim replica holds no history until `dead_node_delay`
   passes), the probe stops N, issues its replacement identity, starts N on the same data and
   waits until every replica is caught up and the placement is even.

Afterwards the writers stop, every acknowledged sample is exported and checked, and both durable
copies of every tablet must agree. WORK/revocation-probe.json records for each phase: the
attempted and refused writes per ingress, the refusal bursts, the longest interval without an
acknowledgement and the errors, when each process applied the list, its revocation counters and
the placement. The exit status is nonzero when a storage process does not apply a list within
--apply-timeout seconds (default 10) or closes no connection of the revoked peer, the revoked
gateway still writes once refused, a write through a storage process fails while the gateway is
revoked, a replacement identity does not serve, a phase does not end within --timeout seconds
(default 120), the final placement is uneven, or the acknowledgement or replica check fails. All
processes share one host, disk and kernel. WORK holds generated credentials. Do not publish it.
"""
import argparse
import importlib.util
import json
import subprocess
import sys
import threading
import time
from pathlib import Path

from wire import write_payload

BENCH = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('rolling', BENCH / 'rolling-upgrade.py')
rolling = importlib.util.module_from_spec(spec)
spec.loader.exec_module(rolling)
online, ql = rolling.online, rolling.ql

API = rolling.API
METRIC = 'revocation_probe'
TABLETS = rolling.TABLETS
WRITERS = 6
GATEWAY = 'gateway'
COUNTERS = ('hourwing_peer_crl_revoked', 'hourwing_peer_crl_refused_total',
            'hourwing_peer_revoked_total{event="handshake"}',
            'hourwing_peer_revoked_total{event="connection"}')


class Writers:
    """Six writers. Each sends one sample per request to the next ingress in its rotation."""

    def __init__(self, ports):
        self.ports = ports
        self.records = []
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

    def run(self, k):
        seq = 0
        rotation = sorted(self.ports)
        while not self.stopped.is_set():
            ingress = rotation[(k + seq) % len(rotation)]
            labels = {'__name__': METRIC, 'w': str(k), 's': str(seq % TABLETS)}
            body = write_payload([(labels, self.base_s + seq, float(seq))])
            started = time.monotonic()
            try:
                code, reply = ql.post(self.ports[ingress], API + '/write', body, timeout=15)
            except OSError as error:
                code, reply = -1, f'connection error: {type(error).__name__}'.encode()
            ended = time.monotonic()
            if code == 204:
                self.acknowledged.add((k, seq))
                error = None
            else:
                error = reply.decode(errors='replace')[:120]
            self.records.append((started, ended, ingress, code, error))
            seq += 1
            time.sleep(0.02)


def by_ingress(records, low, high, origin):
    """rolling-upgrade's phase summary for the writes that started in [low, high), per ingress
    and overall. Times are seconds after `origin`."""
    out = {}
    for ingress in sorted({row[2] for row in records}) + [None]:
        rows = [(start, end, code, error) for start, end, name, code, error in records
                if ingress is None or name == ingress]
        out['all' if ingress is None else ingress] = rolling.phase(rows, low, high, origin)
    return out


def gateway_cut(records, revoked, restarted):
    """When the revoked gateway's writes stopped succeeding: the last acknowledgement and the
    first refusal after the revocation, in seconds after it, and the acknowledgements after that
    refusal and before the restart."""
    rows = sorted((row for row in records if row[2] == GATEWAY and revoked <= row[0] < restarted),
                  key=lambda row: row[0])
    refused = [row for row in rows if row[3] != 204]
    if not refused:
        return {'first_refusal_s': None, 'last_ack_s': None, 'acks_after_refusal': None}
    first = refused[0]
    acks = [row for row in rows if row[3] == 204]
    return {
        'first_refusal_s': round(first[1] - revoked, 2),
        'last_ack_s': round(max((row[1] for row in acks), default=revoked) - revoked, 2),
        'acks_after_refusal': sum(1 for row in acks if row[0] > first[0]),
    }


def first_ack(records, ingress, after):
    ends = [row[1] for row in records if row[2] == ingress and row[3] == 204 and row[0] >= after]
    return round(min(ends) - after, 2) if ends else None


def status(cluster, among):
    """The cluster status from the first of `among` that answers."""
    error = RuntimeError('no process answered')
    for node in among:
        try:
            code, body = ql.get(cluster.http[node], '/api/v1/status/cluster', timeout=3)
        except OSError as failure:
            error = failure
            continue
        if code == 200:
            return json.loads(body)['data']
        error = RuntimeError(f'status HTTP {code} from node {node}')
    raise error


def wait_for(label, check, timeout):
    """Polls `check` until it returns a true value. Returns it and the time, or (None, None)."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            value = check()
        except (OSError, RuntimeError, KeyError, ValueError):
            value = None
        if value:
            return value, time.monotonic()
        time.sleep(0.1)
    print(f'timed out waiting for {label}', file=sys.stderr)
    return None, None


def counters(cluster, nodes):
    out = {}
    for node in nodes:
        try:
            found = ql.metrics(cluster.http[node])
        except (OSError, RuntimeError) as error:
            out[str(node)] = f'unavailable: {error}'
            continue
        out[str(node)] = {name: int(found.get(name, 0)) for name in COUNTERS}
    return out


def failed_over(data, target):
    """Every tablet has a leased primary and a secondary, neither on `target`."""
    return len(data['tablets']) == TABLETS and all(
        t['primary_lease_valid'] and t['secondary_node'] is not None
        and target not in (t['primary_node'], t['secondary_node'])
        and t['primary_node'] != t['secondary_node'] for t in data['tablets'])


def closed(before, after, nodes):
    """Connections each node closed because of a revocation between two counter snapshots."""
    key = COUNTERS[3]
    return {str(n): after[str(n)][key] - before[str(n)][key] for n in nodes
            if isinstance(after.get(str(n)), dict) and isinstance(before.get(str(n)), dict)}


def wait_applied(cluster, nodes, expected, revoked_at, timeout):
    """Seconds after `revoked_at` at which each node's list revoked `expected` certificates."""
    applied = {}
    deadline = revoked_at + timeout
    while len(applied) < len(nodes) and time.monotonic() < deadline:
        for node in nodes:
            if str(node) in applied:
                continue
            try:
                if ql.metrics(cluster.http[node]).get(COUNTERS[0]) == expected:
                    applied[str(node)] = round(time.monotonic() - revoked_at, 2)
            except (OSError, RuntimeError):
                pass
        time.sleep(0.05)
    return {str(node): applied.get(str(node)) for node in nodes}


def cert(binary, tls, *args):
    done = subprocess.run([str(binary), 'cert', '--out', str(tls), *args], capture_output=True,
                          text=True, timeout=60)
    if done.returncode != 0:
        raise RuntimeError(f'hourwing cert {" ".join(args)}: {done.stderr.strip()}')
    return done.stdout.strip().splitlines()


class Gateway:
    def __init__(self, work, binary, port):
        self.work, self.binary, self.port = work, binary, port
        self.proc = None

    def start(self, label):
        cmd = [str(self.binary), '--role', 'gateway', '--tablet-config',
               str(self.work / 'cluster.json'), '--peer-tls-dir', str(self.work / 'tls' / GATEWAY),
               '--listen', f'127.0.0.1:{self.port}', '--threads', '2']
        with open(self.work / f'gateway.{label}.log', 'ab') as log:
            self.proc = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=log, stderr=log)

    def ready(self, timeout):
        def check():
            if self.proc.poll() is not None:
                raise RuntimeError(f'gateway exited with {self.proc.returncode}')
            return ql.get(self.port, '/-/ready', timeout=1)[0] == 200
        return wait_for('the gateway', check, timeout)[1]

    def stop(self):
        if self.proc is None:
            return None
        self.proc.terminate()
        status, _ = ql.reap(self.proc, timeout=30)
        self.proc = None
        return status


def revoke_gateway(cluster, gateway, nodes, args):
    phase = {'revoked': GATEWAY}
    before = counters(cluster, nodes)
    started = time.monotonic()
    phase['cert_output'] = cert(args.hourwing, cluster.work / 'tls', '--revoke', GATEWAY)
    revoked = time.monotonic()
    phase['revoke_command_s'] = round(revoked - started, 2)
    phase['applied_s'] = wait_applied(cluster, nodes, 1, revoked, args.apply_timeout)
    # The revoked gateway keeps running: give it time to try to reconnect.
    time.sleep(5)
    phase['counters'] = counters(cluster, nodes)
    phase['closed_connections'] = closed(before, phase['counters'], nodes)
    cert(args.hourwing, cluster.work / 'tls')
    restarted = time.monotonic()
    phase['old_gateway_exit'] = gateway.stop()
    gateway.start('replacement')
    ready = gateway.ready(args.timeout)
    phase['replacement_ready_s'] = ready and round(ready - restarted, 2)
    time.sleep(3)
    ended = time.monotonic()
    return phase, (started, revoked, restarted, ended)


def revoke_node(cluster, nodes, target, args):
    others = [n for n in nodes if n != target]
    phase = {'revoked': f'node-{target}'}
    before = counters(cluster, others)
    started = time.monotonic()
    phase['cert_output'] = cert(args.hourwing, cluster.work / 'tls', '--revoke', f'node-{target}')
    revoked = time.monotonic()
    phase['revoke_command_s'] = round(revoked - started, 2)
    phase['applied_s'] = wait_applied(cluster, others, 2, revoked, args.apply_timeout)

    def without_target():
        data = status(cluster, others)
        return failed_over(data, target) and data
    data, moved = wait_for(f'every tablet without node {target}', without_target, args.timeout)
    phase['failed_over_s'] = moved and round(moved - revoked, 2)
    phase['placement_without_target'] = data and rolling.placement(data['tablets'], nodes)
    phase['counters'] = counters(cluster, others)
    phase['closed_connections'] = closed(before, phase['counters'], others)
    stopping = time.monotonic()
    cluster.procs[target].terminate()
    phase['exit_status'], _ = ql.reap(cluster.procs[target], timeout=60)
    phase['exit_s'] = round(time.monotonic() - stopping, 2)
    del cluster.procs[target]
    cert(args.hourwing, cluster.work / 'tls')
    launched = time.monotonic()
    cluster.launch(False, 'replacement', nodes=[target])
    ready = rolling.wait_ready(cluster, target, 90)
    phase['replacement_ready_s'] = ready and round(ready - launched, 2)

    def settled():
        data = status(cluster, nodes)
        counts = rolling.placement(data['tablets'], nodes)
        holds = any(target in (t['primary_node'], t['secondary_node']) for t in data['tablets'])
        return rolling.covered(data) and holds and rolling.even(counts) and counts
    counts, even_at = wait_for('an even placement', settled, args.timeout) if ready else (None, None)
    phase['settled_s'] = even_at and round(even_at - launched, 2)
    phase['placement'] = counts
    ended = even_at or time.monotonic()
    return phase, (started, revoked, launched, ended)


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
            if key in actual or remainder or value != seq or labels['s'] != str(seq % TABLETS):
                raise RuntimeError(f'invalid or duplicate point {key}')
            actual.add(key)
    missing = acknowledged - actual
    if missing or not acknowledged:
        raise RuntimeError(f'{len(missing)} missing out of {len(acknowledged)} acknowledged')
    return {'verified': len(acknowledged), 'unacknowledged_visible': len(actual - acknowledged)}


def failures(result, apply_timeout):
    """Every reason the run does not pass."""
    found = []
    if result.get('error'):
        found.append(result['error'])
    for name in ('gateway', 'node'):
        phase = result.get(name)
        if phase is None:
            found.append(f'the {name} phase did not run')
            continue
        for node, applied in phase['applied_s'].items():
            if applied is None or applied > apply_timeout:
                found.append(f'{name}: node {node} did not apply the list')
        for node, count in phase.get('closed_connections', {}).items():
            if count < 1:
                found.append(f'{name}: node {node} closed no connection of the revoked peer')
        if not phase.get('replacement_ready_s'):
            found.append(f'{name}: the replacement identity did not serve')
    gateway = result.get('gateway', {})
    cut = gateway.get('cut', {})
    if cut.get('first_refusal_s') is None:
        found.append('gateway: the revoked gateway was never refused')
    elif cut.get('acks_after_refusal'):
        found.append(f"gateway: {cut['acks_after_refusal']} writes succeeded after the refusal")
    for ingress, summary in gateway.get('writes_while_revoked', {}).items():
        if ingress not in (GATEWAY, 'all') and summary['refused']:
            found.append(f"gateway: {summary['refused']} writes through {ingress} failed")
    if gateway and gateway.get('replacement_first_ack_s') is None:
        found.append('gateway: the replacement gateway acknowledged no write')
    node = result.get('node', {})
    if node and not node.get('failed_over_s'):
        found.append('node: tablets did not fail over without the revoked node')
    if node and not node.get('settled_s'):
        found.append(f"node: no even placement after the replacement: {node.get('placement')}")
    final = result.get('final', {})
    ledger = final.get('ledger', {})
    if ledger.get('verified') is None or ledger['verified'] != result.get('writes', {}).get('204'):
        found.append(f'acknowledgement check failed: {ledger}')
    if final.get('pairs') != TABLETS:
        found.append(f"replica check failed: {final.get('pairs')}")
    return found


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('hourwing', type=Path)
    parser.add_argument('work', type=Path)
    parser.add_argument('--apply-timeout', type=float, default=10.0)
    parser.add_argument('--timeout', type=float, default=120.0)
    args = parser.parse_args()
    args.hourwing = args.hourwing.resolve()
    work = args.work
    if work.exists() and any(work.iterdir()):
        sys.exit(f'{work} must be empty or absent')
    work.mkdir(parents=True, exist_ok=True)
    result = {'binary': rolling.describe(args.hourwing)}
    ql.Cluster.create(work, route_key_shared_k={'large': TABLETS})
    cluster = ql.Cluster(work, args.hourwing, 2)
    nodes = sorted(cluster.http)
    gateway = Gateway(work, args.hourwing, ql.free_ports(1)[0])
    writers = None
    windows = {}
    try:
        cluster.start(True, 'boot')
        settled, _ = rolling.wait_placement(
            cluster, nodes, 60, lambda data, counts: rolling.covered(data) and rolling.even(counts))
        if settled is None:
            raise RuntimeError('the new cluster did not settle')
        gateway.start('boot')
        if gateway.ready(60) is None:
            raise RuntimeError('the gateway did not become ready')
        leader = status(cluster, nodes)['raft']['leader']
        target = max(n for n in nodes if n != leader)
        result.update({'nodes': nodes, 'leader': leader, 'revoked_node': target})
        ports = {GATEWAY: gateway.port}
        ports.update({f'node-{n}': cluster.http[n] for n in nodes if n != target})
        writers = Writers(ports)
        writers.start()
        time.sleep(10)
        result['gateway'], windows['gateway'] = revoke_gateway(cluster, gateway, nodes, args)
        time.sleep(5)
        result['node'], windows['node'] = revoke_node(cluster, nodes, target, args)
        time.sleep(5)
        writers.stop()
        data = status(cluster, nodes)
        (work / 'status-after.json').write_text(json.dumps(data))
        final = {'placement': rolling.placement(data['tablets'], nodes),
                 'counters': counters(cluster, nodes)}
        try:
            final['ledger'] = verify_acknowledgements(cluster.http[leader], writers.acknowledged,
                                                      writers.base_s)
        except (OSError, RuntimeError, ValueError, KeyError) as error:
            final['ledger'] = {'verification_failed': str(error)}
        try:
            final['pairs'] = online.verify_replicas(cluster, data, expected=TABLETS)
        except (OSError, RuntimeError, ValueError, KeyError) as error:
            final['pairs'] = f'failed: {error}'
        result['final'] = final
    except Exception as error:  # noqa: BLE001 - recorded in the result
        result['error'] = f'{type(error).__name__}: {error}'
    finally:
        if writers:
            writers.stop()
        gateway.stop()
        try:
            cluster.stop()
        except (OSError, RuntimeError) as error:
            result['shutdown_error'] = str(error)

    records = sorted(writers.records, key=lambda row: row[0]) if writers else []
    origin = writers.origin if writers and writers.origin else time.monotonic()
    if 'gateway' in windows:
        started, revoked, restarted, ended = windows['gateway']
        phase = result['gateway']
        phase['at_s'] = round(revoked - origin, 2)
        phase['cut'] = gateway_cut(records, revoked, restarted)
        phase['writes_while_revoked'] = by_ingress(records, started, restarted, revoked)
        phase['replacement_first_ack_s'] = first_ack(records, GATEWAY, restarted)
        phase['writes_after_replacement'] = by_ingress(records, restarted, ended, restarted)
    if 'node' in windows:
        started, revoked, launched, ended = windows['node']
        phase = result['node']
        phase['at_s'] = round(revoked - origin, 2)
        phase['writes_while_revoked'] = by_ingress(records, started, launched, revoked)
        phase['writes_after_replacement'] = by_ingress(records, launched, ended, launched)
    if records:
        result['overall'] = by_ingress(records, origin, records[-1][1] + 1e-6, origin)
    codes = {}
    for row in records:
        codes[str(row[3])] = codes.get(str(row[3]), 0) + 1
    result['writes'] = codes
    result['failures'] = failures(result, args.apply_timeout)
    (work / 'revocation-probe.json').write_text(json.dumps(result, indent=1))
    print(json.dumps({key: result.get(key) for key in ('writes', 'failures')}))
    if result['failures']:
        sys.exit('revocation probe failed:\n  ' + '\n  '.join(result['failures']))


if __name__ == '__main__':
    main()
