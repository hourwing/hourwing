#!/usr/bin/env python3
"""Write availability and acknowledged-write durability while a Hourwing Helm release changes shape.

    elasticity-probe.py OUT STEP...

Runs writers against the release's client Service and applies each STEP in turn. After a step the
probe waits until every storage pod is ready and every tablet has a caught-up primary and
secondary, then SETTLE more seconds, before the next step:

  baseline:S     write for S seconds
  delete:N       delete the pod of storage node N: a planned stop (SIGTERM) and a new pod IP
  crash:N        SIGKILL storage node N's process; the container restarts in place
  freeze:N:S     pause the kind node that runs storage node N for S seconds, then resume it
  scale:N        helm upgrade --reuse-values --set storage.replicas=N; waits until the new
                 nodes hold primaries
  rollout        kubectl rollout restart of the storage StatefulSet
  gateways:N     scale the gateway Deployment to N

Environment: HOURWING_URL (http://127.0.0.1:19201), HOURWING_RELEASE (hw), HOURWING_NAMESPACE
(hw), HOURWING_CHART (the chart next to this directory), HOURWING_WRITERS (8), SETTLE (15) and
KUBECONFIG. `freeze` and `crash` reach Kubernetes nodes through `docker`, as kind runs them.

Each writer posts one sample every 20 ms to its own 64 series. OUT/summary.json holds, per step:
writes attempted and acknowledged, HTTP status counts, the longest interval without an
acknowledged write, the half seconds in which every write failed, distinct errors, the time to
converge, and the primaries and secondaries per node afterwards. A heartbeat thread records when
the probe itself was not scheduled for more than 0.25 s (client_stalls), which separates a stalled
client host from a stalled cluster. At the end every writer reads its samples back: an
acknowledged write that is missing fails the probe. OUT/timeline.json has acknowledged and
attempted writes per half second.
"""
import http.client, json, os, struct, subprocess, sys, threading, time
import urllib.error, urllib.parse, urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[2] / 'bench/product-path'))
from wire import field, snappy_literal, varint  # noqa: E402

URL = os.environ.get('HOURWING_URL', 'http://127.0.0.1:19201').rstrip('/')
RELEASE = os.environ.get('HOURWING_RELEASE', 'hw')
NAMESPACE = os.environ.get('HOURWING_NAMESPACE', 'hw')
CHART = os.environ.get('HOURWING_CHART', str(HERE.parent / 'hourwing'))
WRITERS = int(os.environ.get('HOURWING_WRITERS', '8'))
SETTLE = float(os.environ.get('SETTLE', '15'))
INTERVAL = 0.02
SERIES = 64
BUCKET = 0.5


def run(*cmd, check=True):
    done = subprocess.run(cmd, capture_output=True, text=True)
    if check and done.returncode != 0:
        raise RuntimeError(f'{" ".join(cmd)}: {done.stderr.strip() or done.stdout.strip()}')
    return done.stdout


def kubectl(*args, check=True):
    return run('kubectl', '-n', NAMESPACE, *args, check=check)


def request(method, path, body=None, timeout=15):
    headers = {}
    if body is not None:
        headers = {'Content-Encoding': 'snappy', 'Content-Type': 'application/x-protobuf'}
    req = urllib.request.Request(URL + path, data=body, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as reply:
            return reply.status, reply.read()
    except urllib.error.HTTPError as error:
        return error.code, error.read()


def payload(labels, ms, value):
    series = bytearray()
    for key, val in sorted(labels.items()):
        series += field(1, field(1, key.encode()) + field(2, val.encode()))
    series += field(2, b'\x09' + struct.pack('<d', value) + b'\x10' + varint(ms))
    return snappy_literal(bytes(field(1, bytes(series))))


def status():
    try:
        code, body = request('GET', '/api/v1/status/cluster', timeout=5)
    except (OSError, http.client.HTTPException):
        return None
    return json.loads(body)['data'] if code == 200 else None


def placement(data):
    nodes = {n: [0, 0] for n in data['raft']['storage_nodes']}
    for tablet in data['tablets']:
        nodes.setdefault(tablet['primary_node'], [0, 0])[0] += 1
        if tablet.get('secondary_node') is not None:
            nodes.setdefault(tablet['secondary_node'], [0, 0])[1] += 1
    return {str(n): v for n, v in sorted(nodes.items())}


def labelled(component):
    return f'app.kubernetes.io/instance={RELEASE},app.kubernetes.io/component={component}'


STS = kubectl('get', 'statefulset', '-l', labelled('storage'),
              '-o', 'jsonpath={.items[0].metadata.name}').strip()
GATEWAY = kubectl('get', 'deployment', '-l', labelled('gateway'),
                  '-o', 'jsonpath={.items[*].metadata.name}').strip()


def pod(node):
    return f'{STS}-{node - 1}'


def storage_pods():
    items = json.loads(kubectl('get', 'pods', '-l', labelled('storage'), '-o', 'json'))['items']
    return {item['metadata']['name']: item for item in items}


def pod_ready(item):
    statuses = item.get('status', {}).get('containerStatuses') or []
    return bool(statuses) and all(s.get('ready') for s in statuses) \
        and not item['metadata'].get('deletionTimestamp')


def restarts(node):
    return storage_pods()[pod(node)]['status']['containerStatuses'][0]['restartCount']


def replicas():
    return int(kubectl('get', 'statefulset', STS, '-o', 'jsonpath={.spec.replicas}'))


def converged(count, need_primaries):
    pods = storage_pods()
    if len(pods) != count or not all(pod_ready(p) for p in pods.values()):
        return None
    data = status()
    if not data or data['raft'].get('expansion'):
        return None
    raft = data['raft']
    # Nodes 1-3 vote; later storage nodes stay Raft learners.
    if raft['storage_nodes'] != list(range(1, count + 1)) \
            or sorted(raft['members'] + raft['learners']) != raft['storage_nodes']:
        return None
    for tablet in data['tablets']:
        if not (tablet['primary_healthy'] and tablet['primary_lease_valid']
                and tablet['primary_caught_up'] and tablet.get('secondary_node') is not None
                and tablet['secondary_healthy'] and tablet['secondary_caught_up']):
            return None
    spread = placement(data)
    if any(spread.get(str(n), [0, 0])[0] == 0 for n in need_primaries):
        return None
    return spread


def wait_for(label, check, limit):
    deadline = time.monotonic() + limit
    while time.monotonic() < deadline:
        result = check()
        if result is not None and result is not False:
            return result
        time.sleep(0.5)
    raise RuntimeError(f'{label} within {limit}s')


def repair_counters(node):
    text = kubectl('exec', pod(node), '-c', 'hourwing', '--', 'curl', '-fsS',
                   'http://127.0.0.1:9201/metrics', check=False)
    counters = {}
    for line in text.splitlines():
        if line.startswith('hourwing_repair_'):
            name, _, value = line.rpartition(' ')
            counters[name.removeprefix('hourwing_repair_').removesuffix('_total')] = float(value)
    return counters


def kind_node(node):
    return kubectl('get', 'pod', pod(node), '-o', 'jsonpath={.spec.nodeName}').strip()


class Writers:
    def __init__(self):
        self.t0 = time.monotonic()
        self.t0_unix = time.time()
        self.base_ms = (int(time.time()) - 3600) * 1000
        self.stop = threading.Event()
        self.lock = threading.Lock()
        self.records = []
        self.errors = {}
        self.acked = [0] * WRITERS
        self.attempted = [0] * WRITERS
        self.last_ms = [0] * WRITERS
        self.stalls = []
        self.threads = [threading.Thread(target=self.write, args=(k,), daemon=True)
                        for k in range(WRITERS)]
        self.threads.append(threading.Thread(target=self.heartbeat, daemon=True))

    def now(self):
        return time.monotonic() - self.t0

    def heartbeat(self):
        last = self.now()
        while not self.stop.is_set():
            time.sleep(0.05)
            now = self.now()
            if now - last > 0.25:
                with self.lock:
                    self.stalls.append((last, now))
            last = now

    def write(self, k):
        seq = 0
        while not self.stop.is_set():
            ms = self.base_ms + seq * 20
            labels = {'__name__': 'elastic_probe', 'w': str(k), 's': str(seq % SERIES)}
            started = self.now()
            try:
                code, reply = request('POST', '/api/v1/write', payload(labels, ms, float(seq)))
            except (OSError, http.client.HTTPException) as error:
                code, reply = -1, f'{type(error).__name__}: {error}'.encode()
            ended = self.now()
            with self.lock:
                self.attempted[k] += 1
                self.last_ms[k] = ms
                if code == 204:
                    self.acked[k] += 1
                else:
                    message = reply.decode(errors='replace')[:160]
                    first, _, count = self.errors.get(message, (started, 0, 0))
                    self.errors[message] = (first, ended, count + 1)
                self.records.append((started, ended, code))
            seq += 1
            time.sleep(INTERVAL)

    def window(self, start, end):
        with self.lock:
            records = [r for r in self.records if start <= r[0] < end]
            errors = {m: v for m, v in self.errors.items() if v[1] >= start and v[0] < end}
            stalls = [(a, b) for a, b in self.stalls if a < end and b > start]
        codes, buckets = {}, {}
        for begun, _, code in records:
            codes[str(code)] = codes.get(str(code), 0) + 1
            ok, total = buckets.get(int(begun // BUCKET), (0, 0))
            buckets[int(begun // BUCKET)] = (ok + (code == 204), total + 1)
        acks = sorted(ended for _, ended, code in records if code == 204)
        gaps = [b - a for a, b in zip([start] + acks, acks + [end])]
        return {
            'attempted': len(records), 'acknowledged': codes.get('204', 0),
            'rejected': len(records) - codes.get('204', 0), 'codes': codes,
            'longest_no_ack_s': round(max(gaps), 2),
            'all_failing_s': sum(1 for ok, total in buckets.values() if ok == 0) * BUCKET,
            'partly_failing_s': sum(1 for ok, total in buckets.values() if 0 < ok < total) * BUCKET,
            'max_latency_s': round(max((e - b for b, e, _ in records), default=0), 2),
            'client_stalls': [[round(a - start, 2), round(b - a, 2)] for a, b in stalls],
            'errors': {m: [round(f - start, 2), round(l - start, 2), n]
                       for m, (f, l, n) in errors.items()},
        }


def apply(step, before):
    """Runs one step; returns the storage replica count afterwards and nodes that must gain primaries."""
    kind, _, rest = step.partition(':')
    args = rest.split(':') if rest else []
    if kind == 'baseline':
        time.sleep(float(args[0]))
    elif kind == 'delete':
        node = int(args[0])
        uid = storage_pods()[pod(node)]['metadata']['uid']
        kubectl('delete', 'pod', pod(node), '--wait=false')
        wait_for(f'{pod(node)} replaced', lambda: (lambda item: item is not None and pod_ready(item)
                 and item['metadata']['uid'] != uid)(storage_pods().get(pod(node))), 600)
    elif kind == 'crash':
        node = int(args[0])
        count = restarts(node)
        run('docker', 'exec', kind_node(node), 'pkill', '-KILL', '-f', '--',
            f'--tablet-node {node}( |$)')
        wait_for(f'{pod(node)} restarted', lambda: restarts(node) > count
                 and pod_ready(storage_pods()[pod(node)]), 600)
    elif kind == 'freeze':
        node, seconds = int(args[0]), float(args[1])
        host = kind_node(node)
        run('docker', 'pause', host)
        try:
            time.sleep(seconds)
        finally:
            run('docker', 'unpause', host)
    elif kind == 'scale':
        target = int(args[0])
        run('helm', 'upgrade', RELEASE, CHART, '-n', NAMESPACE, '--reuse-values',
            '--set', f'storage.replicas={target}', '--wait', '--timeout', '10m')
        return target, range(before + 1, target + 1)
    elif kind == 'rollout':
        kubectl('rollout', 'restart', f'statefulset/{STS}')
        kubectl('rollout', 'status', f'statefulset/{STS}', '--timeout=30m')
    elif kind == 'gateways':
        if not GATEWAY:
            raise RuntimeError('the release runs no gateways')
        kubectl('scale', f'deployment/{GATEWAY}', f'--replicas={args[0]}')
        kubectl('rollout', 'status', f'deployment/{GATEWAY}', '--timeout=10m')
    else:
        sys.exit(f'unknown step {step}\n{__doc__}')
    return before, ()


def read_back(writers):
    """Per writer: samples present, acknowledged and attempted."""
    end_s = max(writers.last_ms) / 1000 + 1
    span = int(end_s - writers.base_ms / 1000) + 2
    counts = {}
    for k in range(WRITERS):
        query = urllib.parse.urlencode({
            'query': f'sum(count_over_time(elastic_probe{{w="{k}"}}[{span}s]))',
            'time': f'{end_s:.3f}'})
        code, body = request('GET', f'/api/v1/query?{query}', timeout=60)
        if code != 200:
            raise RuntimeError(f'read back writer {k}: HTTP {code} {body[:200]!r}')
        result = json.loads(body)['data']['result']
        present = int(float(result[0]['value'][1])) if result else 0
        counts[str(k)] = [present, writers.acked[k], writers.attempted[k]]
    return counts


def main():
    if len(sys.argv) < 3:
        sys.exit(__doc__)
    out = Path(sys.argv[1])
    out.mkdir(parents=True, exist_ok=True)
    writers = Writers()
    count = replicas()
    initial = wait_for('initial convergence', lambda: converged(count, ()), 600)
    report = {'release': RELEASE, 'writers': WRITERS, 'interval_s': INTERVAL, 'settle_s': SETTLE,
              't0_unix': round(writers.t0_unix, 3), 'initial_placement': initial, 'steps': []}
    for thread in writers.threads:
        thread.start()
    time.sleep(5)
    for step in sys.argv[2:]:
        start = writers.now()
        print(f'[{start:7.1f}s] {step}', flush=True)
        count, need = apply(step, replicas())
        acted = writers.now()
        spread = wait_for(f'convergence after {step}', lambda: converged(count, need), 900)
        converged_at = writers.now()
        time.sleep(SETTLE)
        entry = {'step': step, 'started_s': round(start, 2), 'action_s': round(acted - start, 2),
                 'converged_s': round(converged_at - start, 2),
                 **writers.window(start, writers.now()), 'placement': spread}
        if step.partition(':')[0] in ('delete', 'crash', 'freeze'):
            entry['repair'] = repair_counters(int(step.split(':')[1]))
        primaries = [v[0] for v in spread.values()]
        mean = sum(primaries) / len(primaries)
        entry['max_primary_deviation'] = round(max(abs(p - mean) for p in primaries), 2)
        report['steps'].append(entry)
        print(f'          rejected {entry["rejected"]}/{entry["attempted"]}, longest without an '
              f'ack {entry["longest_no_ack_s"]}s, converged after {entry["converged_s"]}s, '
              f'primaries/secondaries {spread}', flush=True)
    writers.stop.set()
    for thread in writers.threads:
        thread.join()
    counts = read_back(writers)
    total = writers.window(0, writers.now())
    total.pop('errors')
    missing = {k: acked - present for k, (present, acked, _) in counts.items() if present < acked}
    report.update({
        'total': total, 'read_back': counts, 'acknowledged_missing': missing,
        'unacknowledged_present': sum(max(0, p - a) for p, a, _ in counts.values()),
        'present_beyond_attempted': sum(max(0, p - t) for p, _, t in counts.values()),
    })
    (out / 'summary.json').write_text(json.dumps(report, indent=1))
    with writers.lock:
        buckets = {}
        for begun, _, code in writers.records:
            ok, attempts = buckets.get(int(begun // BUCKET), (0, 0))
            buckets[int(begun // BUCKET)] = (ok + (code == 204), attempts + 1)
    (out / 'timeline.json').write_text(json.dumps(
        [[round(b * BUCKET, 1), ok, attempts] for b, (ok, attempts) in sorted(buckets.items())]))
    print(json.dumps({'acknowledged_missing': missing, 'total': total}), flush=True)
    if missing or report['present_beyond_attempted']:
        sys.exit('read-back check failed')


if __name__ == '__main__':
    main()
