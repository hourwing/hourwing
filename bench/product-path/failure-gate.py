#!/usr/bin/env python3
"""Single-host failure gate: power loss, network partitions and a slow disk under writes.

    failure-gate.py BINARY WORK --fault power-host|power-node|partition|slow-disk
                    [--cycles N] [--interval LOW HIGH] [--down S] [--delay-ms MS] [--seed N]
                    [--batch N] [--disk-mib MIB] [--memory-mib MIB] [--timeout S] [--keep]

Linux only. Needs passwordless sudo for modprobe, losetup, blockdev, dmsetup, mkfs.ext4, mount,
umount, chown, mkdir, rmdir and iptables.

The probe creates a loopback RF=2 cluster of three processes with 32 tablets in WORK. Each process
keeps its data on its own ext4 file system on a device-mapper device over a loop device backed by
a sparse file in WORK, mounted with `noauto_da_alloc` so that ext4 does not flush a file's data
when it is renamed over another one. Six writers each send one request every 20 ms to a process
that is up:
--batch samples (default 10), one per series of the writer, at the same timestamp. The probe keeps
the outcome of every request as an external ledger. After --interval seconds of writes (drawn
uniformly, default 20 to 40) it injects a fault, ends it, waits until every tablet has a leased
primary and a caught-up secondary again and checks the ledger. It repeats this --cycles times
(default 5). Odd cycles pick the control-plane leader and even cycles a follower, in turn.

- `power-host`: every disk loses power at once. One shell command suspends the devices without
  freezing the file systems, loads dm-flakey `error_writes` tables and resumes them, then every
  process gets SIGKILL. From then on every write and cache flush fails, so nothing that is not on
  disk can be acknowledged. What the disks completed before the switch stays, and what was only
  in memory, the page cache and the uncommitted ext4 journal, is lost: a power cut with disks that
  have no volatile write cache. Writes a disk completed but had not flushed are not dropped.
  After --down seconds (default 0) the probe unmounts the file systems, restores linear tables,
  mounts them again (ext4 replays its journal) and starts the processes on the same data.
- `power-node`: the same for the disk of one process while the others keep serving.
- `partition`: every process runs in its own cgroup, and iptables drops the peer traffic it
  sends to the processes on the other side for --down seconds (default 15). Cycles rotate
  through isolating the leader, cutting the link between the leader and one follower, and
  isolating a follower. HTTP keeps working, so the writers still reach every process.
- `slow-disk`: the disk of one process delays every write and flush by --delay-ms (default 50)
  for --down seconds (default 20). The process must count slow syncs in
  `hourwing_storage_slow_syncs_total`.

While a process is powered off the writers skip it, like a load balancer, and return to it once
it is ready. A check exports every series and judges the requests whose response had arrived
before the export started: every acknowledged request must be visible with all its samples and
values, and no sample that an earlier check saw may have disappeared, acknowledged or not (reads
return only committed data, which both disks had synced). A refused request may be absent, partly
or fully visible. At the end the writers stop and the probe waits for balanced placement, checks
the ledger again, compares both durable copies of every tablet and stops the processes with
SIGTERM.

WORK/failure-gate.json records for every cycle the fault, the victims, the leader and term before
and during the fault, the timing of each step, writes, refusal bursts, errors and acknowledgement
latency before, during and after the fault, the repair counters of restarted processes or the
sync counters of a slowed one, and the ledger; plus 0.5-second buckets of acknowledged and
attempted writes. The exit status is nonzero when an acknowledged sample is missing or wrong, a
visible sample disappears, a process does not restart or the cluster does not recover within
--timeout, a slowed disk is not counted, the final placement is uneven, the replica check fails
or a process does not stop cleanly. All processes share one host and kernel, and every fault
ends before the next one starts. WORK holds generated credentials and the disk images. Do not
publish it.
"""
import argparse
import importlib.util
import json
import os
import random
import signal
import struct
import subprocess
import sys
import threading
import time
from collections import Counter
from pathlib import Path
from urllib.parse import urlencode

from wire import field, snappy_literal, varint

BENCH = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('rolling', BENCH / 'rolling-upgrade.py')
rolling = importlib.util.module_from_spec(spec)
spec.loader.exec_module(rolling)
online = rolling.online
ql = rolling.ql

API = rolling.API
METRIC = 'failure_gate'
TABLETS = rolling.TABLETS
WRITERS = 6
STEP_MS = 100
BUCKET_S = 0.5
BEFORE_S = 10.0
UNMOUNT_PATIENCE_S = 30
FAULTS = ('power-host', 'power-node', 'partition', 'slow-disk')
DEFAULT_DOWN_S = {'power-host': 0.0, 'power-node': 0.0, 'partition': 15.0, 'slow-disk': 20.0}


def payload(rows):
    """Remote write 1.0 for (labels, milliseconds, value) rows."""
    raw = bytearray()
    for labels, ms, value in rows:
        series = bytearray()
        for key, val in sorted(labels.items()):
            series += field(1, field(1, key.encode()) + field(2, val.encode()))
        series += field(2, b'\x09' + struct.pack('<d', value) + b'\x10' + varint(ms))
        raw += field(1, series)
    return snappy_literal(raw)


def sudo(*args):
    return subprocess.run(['sudo', '-n', *map(str, args)], check=True, capture_output=True,
                          text=True)


class Disks:
    """One ext4 file system per process on a device-mapper device over a loop device."""

    def __init__(self, work, nodes, mib):
        self.work, self.nodes, self.mib = work, list(nodes), mib
        self.tag = f'hwfg{os.getpid()}'
        self.loop, self.sectors, self.created, self.mounted = {}, {}, set(), set()

    def create(self):
        sudo('modprobe', 'dm-flakey')
        sudo('modprobe', 'dm-delay')
        (self.work / 'disks').mkdir()
        for node in self.nodes:
            image = self.work / 'disks' / f'node-{node}.img'
            with open(image, 'wb') as out:
                out.truncate(self.mib << 20)
            self.loop[node] = sudo('losetup', '--find', '--show', image).stdout.strip()
            self.sectors[node] = int(sudo('blockdev', '--getsz', self.loop[node]).stdout)
            sudo('dmsetup', 'create', self.name(node), '--table', self.linear(node))
            self.created.add(node)
            sudo('mkfs.ext4', '-q', '-F', self.device(node))
            self.mount(node)
            sudo('chown', f'{os.getuid()}:{os.getgid()}', self.mountpoint(node))
            (self.mountpoint(node) / 'lost+found').rmdir()

    def name(self, node):
        return f'{self.tag}-{node}'

    def device(self, node):
        return f'/dev/mapper/{self.name(node)}'

    def mountpoint(self, node):
        return self.work / f'data-{node}'

    def linear(self, node):
        return f'0 {self.sectors[node]} linear {self.loop[node]} 0'

    def failing(self, node):
        return f'0 {self.sectors[node]} flakey {self.loop[node]} 0 0 86400 1 error_writes'

    def delaying(self, node, ms):
        dev = self.loop[node]
        return f'0 {self.sectors[node]} delay {dev} 0 0 {dev} 0 {ms} {dev} 0 {ms}'

    def mount(self, node):
        sudo('mount', '-o', 'noauto_da_alloc', self.device(node), self.mountpoint(node))
        self.mounted.add(node)

    def unmount(self, node):
        deadline = time.monotonic() + UNMOUNT_PATIENCE_S
        while True:
            try:
                sudo('umount', self.mountpoint(node))
                self.mounted.discard(node)
                return
            except subprocess.CalledProcessError:
                if time.monotonic() > deadline:
                    raise
                time.sleep(0.5)

    def switch(self, nodes, table):
        """Loads `table(node)` for every node while all of them are suspended. The devices are
        suspended one after another. Returns the start and end of the command."""
        names = [self.name(node) for node in nodes]
        steps = [f'dmsetup suspend --nolockfs {name}' for name in names]
        steps += [f"dmsetup load {self.name(node)} --table '{table(node)}'" for node in nodes]
        steps += [f'dmsetup resume {name}' for name in names]
        started = time.monotonic()
        sudo('sh', '-c', ' && '.join(steps))
        return started, time.monotonic()

    def remount(self, nodes):
        """Unmounts the failed file systems, restores the devices and mounts them again."""
        for node in nodes:
            self.unmount(node)
        self.switch(nodes, self.linear)
        for node in nodes:
            self.mount(node)

    def close(self, keep):
        errors = []
        for node in sorted(self.mounted):
            try:
                self.unmount(node)
            except subprocess.CalledProcessError as error:
                errors.append(f'umount {node}: {error.stderr.strip()}')
        for node in sorted(self.created):
            try:
                sudo('dmsetup', 'remove', '--retry', self.name(node))
            except subprocess.CalledProcessError as error:
                errors.append(f'dmsetup remove {node}: {error.stderr.strip()}')
        for node, loop in sorted(self.loop.items()):
            try:
                sudo('losetup', '-d', loop)
            except subprocess.CalledProcessError as error:
                errors.append(f'losetup -d {node}: {error.stderr.strip()}')
        if not keep and not errors:
            for image in (self.work / 'disks').glob('*.img'):
                image.unlink()
        return errors


class Network:
    """Puts every process in its own cgroup and drops the peer traffic between chosen pairs.

    The cgroups live under a subtree delegated to this user, and the probe moves itself into
    it, so a process can enter its cgroup before it runs and every socket it creates, including
    the ones it accepts, belongs to that cgroup. Dropping a process's packets to the peer port of
    another stops every request in both directions; responses already on the wire may still
    arrive."""

    def __init__(self, work, nodes):
        self.nodes = list(nodes)
        self.tag = f'hwfg{os.getpid()}'
        self.root = Path('/sys/fs/cgroup') / self.tag
        self.chain = self.tag.upper()
        self.peer = {int(n): port for n, port in
                     json.loads((work / 'layout.json').read_text())['peer'].items()}
        self.original = None
        self.made = self.hooked = False

    def create(self):
        sudo('mkdir', self.root, self.root / 'probe',
             *[self.root / f'node-{node}' for node in self.nodes])
        self.made = True
        sudo('chown', '-R', f'{os.getuid()}:{os.getgid()}', self.root)
        self.original = Path('/proc/self/cgroup').read_text().strip().split('::', 1)[1]
        self.move(os.getpid(), self.root / 'probe')
        sudo('iptables', '-N', self.chain)
        sudo('iptables', '-I', 'OUTPUT', '-o', 'lo', '-j', self.chain)
        self.hooked = True

    @staticmethod
    def move(pid, cgroup):
        sudo('sh', '-c', f'echo {pid} > {cgroup}/cgroup.procs')

    def wrap(self, node, cmd):
        """`cmd` started inside the cgroup of `node`: a shell moves itself there and execs."""
        procs = self.root / f'node-{node}' / 'cgroup.procs'
        return ['sh', '-c', 'echo $$ > "$0" && exec "$@"', str(procs), *cmd]

    def block(self, links):
        for a, b in links:
            for source, target in ((a, b), (b, a)):
                sudo('iptables', '-A', self.chain, '-p', 'tcp', '-m', 'cgroup', '--path',
                     f'{self.tag}/node-{source}', '--dport', self.peer[target], '-j', 'DROP')

    def heal(self):
        sudo('iptables', '-F', self.chain)

    def close(self):
        errors = []
        if self.hooked:
            for args in (('-D', 'OUTPUT', '-o', 'lo', '-j', self.chain), ('-F', self.chain),
                         ('-X', self.chain)):
                try:
                    sudo('iptables', *args)
                except subprocess.CalledProcessError as error:
                    errors.append(f"iptables {' '.join(args)}: {error.stderr.strip()}")
        if self.made:
            try:
                if self.original is not None:
                    self.move(os.getpid(), Path('/sys/fs/cgroup' + self.original))
                sudo('rmdir', *[self.root / f'node-{node}' for node in self.nodes],
                     self.root / 'probe', self.root)
            except subprocess.CalledProcessError as error:
                errors.append(f'cgroup cleanup: {error.stderr.strip()}')
        return errors


class GateCluster(ql.Cluster):
    """The benchmark cluster, with each process optionally started inside its cgroup."""

    network = None

    def launch(self, bootstrap, label, *, nodes=None):
        tls = self.work / 'tls'
        if not tls.exists():
            subprocess.run([str(self.binary), 'cert', '--out', str(tls)], check=True,
                           stdout=subprocess.DEVNULL)
        for node in self.http if nodes is None else nodes:
            cmd = [str(self.binary), '--tablet-cluster-dir', str(self.work / f'data-{node}'),
                   '--tablet-config', str(self.work / 'cluster.json'),
                   '--peer-tls-dir', str(tls / f'node-{node}'),
                   '--tablet-node', str(node), '--listen', f'127.0.0.1:{self.http[node]}',
                   '--threads', str(self.threads), *self.server_args]
            if bootstrap:
                cmd.append('--tablet-bootstrap')
            if self.network:
                cmd = self.network.wrap(node, cmd)
            with open(self.work / f'node-{node}.{label}.log', 'ab') as log:
                self.procs[node] = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=log,
                                                    stderr=log)


class Writers:
    """Six writers. Each sends one request of `batch` samples to the next process that is up."""

    def __init__(self, ports, batch):
        self.ports, self.batch = ports, batch
        self.down = frozenset()
        self.records = []
        self.outcomes = {}
        self.seen = {}
        self.lock = threading.Lock()
        self.base_ms = (int(time.time()) - 7200) * 1000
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

    def completed(self):
        """{(writer, seq): acknowledged} for every request whose response has arrived."""
        with self.lock:
            return dict(self.outcomes)

    def run(self, k):
        seq = 0
        while not self.stopped.is_set():
            rotation = [n for n in sorted(self.ports) if n not in self.down] or sorted(self.ports)
            node = rotation[(k + seq) % len(rotation)]
            ms = self.base_ms + seq * STEP_MS
            body = payload([({'__name__': METRIC, 'w': str(k), 's': str(s)}, ms, float(seq))
                            for s in range(self.batch)])
            started = time.monotonic()
            try:
                code, reply = ql.post(self.ports[node], API + '/write', body, timeout=15)
            except OSError as error:
                code, reply = -1, f'connection error: {type(error).__name__}'.encode()
            ended = time.monotonic()
            error = None if code == 204 else reply.decode(errors='replace')[:120]
            with self.lock:
                self.outcomes[k, seq] = code == 204
            self.records.append((started, ended, code, error))
            seq += 1
            time.sleep(0.02)


def visible_requests(rows, k, base_ms, batch):
    """Counts the visible samples of each request of writer `k` in exported `rows` and checks
    every sample. Returns {seq: samples}."""
    found = Counter()
    points = set()
    for row in rows:
        labels = row['metric']
        if labels.get('__name__') != METRIC or labels.get('w') != str(k):
            raise RuntimeError(f'unexpected series {labels}')
        series = int(labels['s'])
        if not 0 <= series < batch or len(row['timestamps']) != len(row['values']):
            raise RuntimeError(f'malformed series {labels}')
        for ms, value in zip(row['timestamps'], row['values']):
            seq, remainder = divmod(ms - base_ms, STEP_MS)
            if remainder or seq < 0 or value != seq or (series, seq) in points:
                raise RuntimeError(f'unexpected point {labels} at {ms}: {value}')
            points.add((series, seq))
            found[seq] += 1
    return found


def compare(completed, visible, seen, batch):
    """Judges the requests in `completed` ({(writer, seq): acknowledged}) against `visible`
    ({(writer, seq): samples}) and the samples an earlier check saw (`seen`, updated)."""
    missing, vanished = [], []
    report = Counter()
    for key, acknowledged in sorted(completed.items()):
        count = visible.get(key, 0)
        if count > batch:
            raise RuntimeError(f'request {key} has {count} samples, more than it carried')
        if count < seen.get(key, 0):
            vanished.append(key)
        seen[key] = max(count, seen.get(key, 0))
        if acknowledged:
            report['acknowledged'] += 1
            if count < batch:
                missing.append(key)
        elif count == batch:
            report['unacknowledged_visible'] += 1
        elif count:
            report['unacknowledged_partial'] += 1
    return {'judged': len(completed), 'acknowledged': report['acknowledged'],
            'missing': len(missing), 'missing_examples': [list(key) for key in missing[:5]],
            'vanished': len(vanished), 'vanished_examples': [list(key) for key in vanished[:5]],
            'unacknowledged_visible': report['unacknowledged_visible'],
            'unacknowledged_partial': report['unacknowledged_partial']}


def verify(cluster, writers, nodes):
    """Exports every writer's series through the first of `nodes` that is running."""
    completed = writers.completed()
    port = cluster.http[next(n for n in nodes if n in cluster.procs)]
    visible = {}
    for k in range(WRITERS):
        query = urlencode({'match[]': f'{METRIC}{{w="{k}"}}'})
        code, body = ql.get(port, f'{API}/export?{query}', timeout=120)
        if code != 200:
            raise RuntimeError(f'export failed with HTTP {code}: {body[:200]!r}')
        rows = [json.loads(line) for line in body.splitlines()]
        for seq, count in visible_requests(rows, k, writers.base_ms, writers.batch).items():
            visible[k, seq] = count
    return compare(completed, visible, writers.seen, writers.batch)


def victims_for(fault, index, leader, nodes):
    """The processes a cycle affects: all for `power-host`, else the leader on odd cycles and
    the followers in turn on even ones."""
    if fault == 'power-host':
        return list(nodes)
    followers = [node for node in nodes if node != leader]
    if index % 2 == 1 or not followers:
        return [leader]
    return [followers[(index // 2 - 1) % len(followers)]]


def partition_for(index, leader, nodes):
    """(pattern, links) for a partition cycle: isolate the leader, cut the link between the
    leader and a follower, then isolate a follower, followers taken in turn."""
    followers = [node for node in nodes if node != leader]
    turn = (index - 1) // 3
    follower = followers[turn % len(followers)]
    kind = (index - 1) % 3
    if kind == 0:
        return 'isolate-leader', [[leader, node] for node in followers]
    if kind == 1:
        return 'cut-leader-link', [[leader, follower]]
    return 'isolate-follower', [[follower, node] for node in nodes if node != follower]


def counters(cluster, node, prefix):
    try:
        return {k: v for k, v in ql.metrics(cluster.http[node]).items() if k.startswith(prefix)}
    except (OSError, RuntimeError) as error:
        return {'unavailable': str(error)}


def repair_counters(cluster, node):
    found = counters(cluster, node, 'hourwing_repair_')
    return {k.removeprefix('hourwing_repair_').removesuffix('_total'): v
            for k, v in found.items()}


def sync_counters(cluster, node):
    found = ql.metrics(cluster.http[node])
    return {'slow_syncs': found.get('hourwing_storage_slow_syncs_total'),
            'sync_data_max_s': found.get('hourwing_operation_max_seconds{stage="sync_data"}'),
            'sync_all_max_s': found.get('hourwing_operation_max_seconds{stage="sync_all"}')}


def status_from(cluster, nodes):
    """The cluster status from the first of `nodes` that answers."""
    for node in nodes:
        if node not in cluster.procs:
            continue
        try:
            code, body = ql.get(cluster.http[node], '/api/v1/status/cluster', timeout=3)
        except OSError:
            continue
        if code == 200:
            return json.loads(body)['data']
    return None


def log_tail(cluster, node, label, lines=20):
    try:
        return (cluster.work / f'node-{node}.{label}.log').read_text(
            errors='replace').splitlines()[-lines:]
    except OSError:
        return []


def power_off(cluster, disks, writers, victims, cycle, args):
    """Cuts power to the victims' disks and restarts them. Returns the end of the fault."""
    started, switched = disks.switch(victims, disks.failing)
    for node in victims:
        cluster.procs[node].kill()
    writers.down = writers.down | set(victims)
    cycle['switch_ms'] = round((switched - started) * 1000, 1)
    for node in victims:
        cluster.procs.pop(node).wait(timeout=60)
    cycle['exited_s'] = round(time.monotonic() - started, 2)
    time.sleep(args.down)
    disks.remount(victims)
    cycle['remounted_s'] = round(time.monotonic() - started, 2)
    label = f"cycle{cycle['index']}"
    cluster.launch(False, label, nodes=victims)
    launched = time.monotonic()
    cycle['launched_s'] = round(launched - started, 2)
    ready = {}
    for node in victims:
        at = rolling.wait_ready(cluster, node, args.timeout)
        if at is None:
            cycle['error'] = f'node {node} did not become ready'
            cycle['log_tail'] = log_tail(cluster, node, label)
            return launched
        ready[str(node)] = round(at - started, 2)
    cycle['ready_s'] = ready
    writers.down = writers.down - set(victims)
    return launched


def partition(cluster, network, nodes, cycle, args):
    leader = cycle['leader_before']
    pattern, links = partition_for(cycle['index'], leader, nodes)
    cycle['pattern'], cycle['links'] = pattern, links
    network.block(links)
    time.sleep(args.down)
    isolated = {node for node in nodes if sum(node in link for link in links) == len(nodes) - 1}
    majority = [node for node in nodes if node not in isolated]
    during = status_from(cluster, majority)
    if during is not None:
        cycle['leader_during'] = during['raft']['leader']
        cycle['term_during'] = during['raft']['term']
        cycle['placement_during'] = rolling.placement(during['tablets'], nodes)
    network.heal()
    return time.monotonic()


def slow_disk(cluster, disks, victims, cycle, args):
    before = {str(node): sync_counters(cluster, node) for node in victims}
    disks.switch(victims, lambda node: disks.delaying(node, args.delay_ms))
    time.sleep(args.down)
    disks.switch(victims, disks.linear)
    restored = time.monotonic()
    after = {str(node): sync_counters(cluster, node) for node in victims}
    cycle['sync'] = {'before': before, 'after': after}
    return restored


def run_cycle(cluster, disks, network, writers, nodes, index, args):
    """One fault and the recovery. Returns the record and its (before, start, end, covered)
    times."""
    cycle = {'index': index, 'fault': args.fault}
    raft = rolling.cluster_status(cluster)['raft']
    cycle['leader_before'], cycle['term_before'] = raft['leader'], raft['term']
    victims = victims_for(args.fault, index, raft['leader'], nodes)
    started = time.monotonic()
    if args.fault == 'partition':
        ended = partition(cluster, network, nodes, cycle, args)
    else:
        cycle['victims'] = victims
        if args.fault == 'slow-disk':
            ended = slow_disk(cluster, disks, victims, cycle, args)
        else:
            ended = power_off(cluster, disks, writers, victims, cycle, args)
    cycle['ended_s'] = round(ended - started, 2)
    if cycle.get('error'):
        return cycle, (started - BEFORE_S, started, ended, time.monotonic())
    covered, changes = rolling.wait_placement(cluster, nodes, args.timeout,
                                              lambda data, counts: rolling.covered(data))
    if covered is None:
        cycle['error'] = 'tablets were not covered again'
        return cycle, (started - BEFORE_S, started, ended, time.monotonic())
    cycle['covered_s'] = round(covered - started, 2)
    cycle['placements'] = [[round(at - started, 2), counts] for at, counts in changes]
    if args.fault.startswith('power'):
        cycle['repair'] = {str(node): repair_counters(cluster, node) for node in victims}
    cycle['ledger'] = verify(cluster, writers, nodes)
    return cycle, (started - BEFORE_S, started, ended, covered)


def finish(cluster, writers, nodes, args):
    final = {}
    settled, _ = rolling.wait_placement(
        cluster, nodes, args.timeout,
        lambda data, counts: rolling.covered(data) and rolling.even(counts))
    final['balanced'] = settled is not None
    time.sleep(5)
    writers.stop()
    data = rolling.cluster_status(cluster)
    (cluster.work / 'status-after.json').write_text(json.dumps(data))
    final['placement'] = rolling.placement(data['tablets'], nodes)
    try:
        final['ledger'] = verify(cluster, writers, nodes)
    except (OSError, RuntimeError, ValueError, KeyError) as error:
        final['ledger'] = {'verification_failed': str(error)}
    try:
        final['pairs'] = online.verify_replicas(cluster, data, expected=TABLETS)
    except (OSError, RuntimeError, ValueError, KeyError) as error:
        final['pairs'] = f'failed: {error}'
    return final


def failures(result):
    """Every reason the run fails."""
    found = []
    for cycle in result['cycles']:
        name = f"cycle {cycle['index']} ({cycle['fault']})"
        if cycle.get('error'):
            found.append(f"{name}: {cycle['error']}")
        ledger = cycle.get('ledger')
        if ledger is not None and (ledger.get('missing') or ledger.get('vanished')):
            found.append(f'{name}: acknowledged or visible writes lost: {ledger}')
        for node, sync in cycle.get('sync', {}).get('after', {}).items():
            before = cycle['sync']['before'][node]['slow_syncs'] or 0
            if (sync['slow_syncs'] or 0) <= before:
                found.append(f'{name}: node {node} counted no slow sync on a slowed disk')
    if len(result['cycles']) < result['planned_cycles']:
        found.append(f"{len(result['cycles'])} of {result['planned_cycles']} cycles ran")
    final = result.get('final', {})
    if final.get('error'):
        found.append(f"final: {final['error']}")
    if not final.get('balanced'):
        found.append(f"uneven or incomplete final placement: {final.get('placement')}")
    ledger = final.get('ledger', {})
    if (ledger.get('missing') != 0 or ledger.get('vanished') != 0
            or ledger.get('acknowledged') != result['writes'].get('204', 0)):
        found.append(f'acknowledgement check failed: {ledger}')
    if final.get('pairs') != TABLETS:
        found.append(f"replica check failed: {final.get('pairs')}")
    for error in result.get('shutdown_errors', []):
        found.append(f'shutdown: {error}')
    return found


def latency(records, low, high):
    """Median and 99th percentile of acknowledged requests that started in [low, high)."""
    times = sorted(end - start for start, end, code, _ in records
                   if code == 204 and low <= start < high)
    if not times:
        return {'ack_p50_s': None, 'ack_p99_s': None}
    return {'ack_p50_s': round(times[len(times) // 2], 3),
            'ack_p99_s': round(times[min(len(times) - 1, int(len(times) * 0.99))], 3)}


def summarize(result, writers, windows):
    records = sorted(writers.records)
    origin = writers.origin or time.monotonic()
    for cycle, (before, started, ended, covered) in zip(result['cycles'], windows):
        for key, low, high in (('before', before, started), ('during', started, ended),
                               ('after', ended, covered)):
            cycle[key] = rolling.phase(records, low, high, started) | latency(records, low, high)
        acks = [start for start, _, code, _ in records if code == 204 and start >= started]
        cycle['first_ack_after_s'] = round(min(acks) - started, 2) if acks else None
    result['writes'] = dict(Counter(str(code) for _, _, code, _ in records))
    buckets = {}
    for start, _, code, _ in records:
        ok, total = buckets.get(int((start - origin) // BUCKET_S), (0, 0))
        buckets[int((start - origin) // BUCKET_S)] = (ok + (code == 204), total + 1)
    return [[round(b * BUCKET_S, 1), ok, total] for b, (ok, total) in sorted(buckets.items())]


def stop_on_sigterm(*_):
    sys.exit('stopped by SIGTERM')


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('binary', type=Path)
    parser.add_argument('work', type=Path)
    parser.add_argument('--fault', choices=FAULTS, required=True)
    parser.add_argument('--cycles', type=int, default=5)
    parser.add_argument('--interval', type=float, nargs=2, default=(20.0, 40.0),
                        metavar=('LOW', 'HIGH'),
                        help='seconds of writes before each fault, drawn uniformly (default 20 40)')
    parser.add_argument('--down', type=float,
                        help='seconds powered off, partitioned or slowed (default 0, 0, 15, 20)')
    parser.add_argument('--delay-ms', type=int, default=50,
                        help='delay of every write and flush on a slowed disk (default 50)')
    parser.add_argument('--seed', type=int, default=1)
    parser.add_argument('--batch', type=int, default=10, help='samples per request (default 10)')
    parser.add_argument('--disk-mib', type=int, default=4096,
                        help='size of each sparse disk image (default 4096)')
    parser.add_argument('--memory-mib', type=int, default=1024,
                        help='--memory-budget-mib for each process (default 1024)')
    parser.add_argument('--timeout', type=float, default=180.0,
                        help='seconds to restart and recover after a fault (default 180)')
    parser.add_argument('--keep', action='store_true', help='keep the disk images')
    args = parser.parse_args()
    if args.down is None:
        args.down = DEFAULT_DOWN_S[args.fault]
    if not sys.platform.startswith('linux'):
        sys.exit('failure-gate.py needs Linux, the device mapper and iptables')
    work = args.work.resolve()
    if work.exists() and any(work.iterdir()):
        sys.exit(f'{work} must be empty or absent')
    work.mkdir(parents=True, exist_ok=True)
    signal.signal(signal.SIGTERM, stop_on_sigterm)
    binary = args.binary.resolve()
    rng = random.Random(args.seed)
    result = {'binary': rolling.describe(binary), 'fault': args.fault,
              'planned_cycles': args.cycles, 'interval_s': list(args.interval),
              'down_s': args.down, 'delay_ms': args.delay_ms, 'seed': args.seed,
              'batch': args.batch, 'writers': WRITERS, 'cycles': []}
    ql.Cluster.create(work, route_key_shared_k={'large': TABLETS})
    cluster = GateCluster(work, binary, 2,
                          server_args=('--memory-budget-mib', str(args.memory_mib)))
    nodes = sorted(cluster.http)
    result['nodes'] = nodes
    disks = Disks(work, nodes, args.disk_mib)
    network = Network(work, nodes) if args.fault == 'partition' else None
    writers = Writers(cluster.http, args.batch)
    windows = []
    try:
        disks.create()
        if network:
            network.create()
            cluster.network = network
        cluster.start(True, 'boot')
        settled, _ = rolling.wait_placement(
            cluster, nodes, 60, lambda data, counts: rolling.covered(data) and rolling.even(counts))
        if settled is None:
            raise RuntimeError('the new cluster did not settle')
        writers.start()
        for index in range(1, args.cycles + 1):
            time.sleep(rng.uniform(*args.interval))
            cycle, window = run_cycle(cluster, disks, network, writers, nodes, index, args)
            result['cycles'].append(cycle)
            windows.append(window)
            print(json.dumps({key: cycle.get(key) for key in (
                'index', 'victims', 'pattern', 'leader_before', 'leader_during', 'ready_s',
                'ended_s', 'covered_s', 'sync', 'ledger', 'error')}), flush=True)
            ledger = cycle.get('ledger') or {}
            if cycle.get('error') or ledger.get('missing') or ledger.get('vanished'):
                break
        else:
            result['final'] = finish(cluster, writers, nodes, args)
    except (Exception, SystemExit) as error:
        result['final'] = {'error': f'{type(error).__name__}: {error}'}
    finally:
        writers.stop()
        result['shutdown_errors'] = []
        try:
            cluster.stop()
        except (OSError, RuntimeError) as error:
            result['shutdown_errors'].append(str(error))
        for proc in cluster.procs.values():
            proc.kill()
            proc.wait()
        if network:
            result['shutdown_errors'] += network.close()
        result['shutdown_errors'] += disks.close(args.keep)
    result.setdefault('final', {'error': 'stopped after a failed cycle'})
    timeline = summarize(result, writers, windows)
    result['failures'] = failures(result)
    (work / 'failure-gate.json').write_text(
        json.dumps({'result': result, 'timeline': timeline}, indent=1))
    print(json.dumps({k: v for k, v in result.items() if k != 'cycles'}))
    if result['failures']:
        sys.exit('failure gate failed:\n  ' + '\n  '.join(result['failures']))


if __name__ == '__main__':
    main()
