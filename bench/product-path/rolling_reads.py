"""Optional PromQL checks over the rolling-upgrade writers' append-only history."""

import http.client
import json
import socket
import threading
import time
from urllib.parse import urlencode


INTERVAL_S = 0.05
TIMEOUT_S = 2


def outcome(status, body, labels, timestamp_s, seq):
    """A one-second range at the write time must contain exactly the original raw point."""
    if status in (408, 504):
        return 'timeout'
    try:
        doc = json.loads(body)
        if doc.get('errorType') == 'timeout':
            return 'timeout'
        if status != 200 or doc['status'] != 'success':
            return 'error'
        data = doc['data']
        rows = data['result']
        if data['resultType'] != 'matrix' or not isinstance(rows, list):
            return 'error'
        if not rows:
            return 'empty'
        if len(rows) != 1 or rows[0]['metric'] != labels or 'histograms' in rows[0]:
            return 'wrong'
        points = rows[0]['values']
        if points == []:
            return 'empty'
        if not isinstance(points, list) or len(points) != 1:
            return 'wrong'
        if not isinstance(points[0], list) or len(points[0]) != 2:
            return 'error'
        stamp, value = points[0]
        if (type(stamp) not in (int, float) or stamp != timestamp_s
                or not isinstance(value, str) or float(value) != seq):
            return 'wrong'
        return 'ok'
    except (AttributeError, KeyError, TypeError, ValueError):
        return 'error'


def phase(records, low, high):
    """As for writes, charge a request to the half-open window in which it started."""
    counts = dict(attempts=0, ok=0, error=0, empty=0, wrong=0, timeout=0)
    nodes = {}
    last, gap = low, 0.0
    for row in records:
        start = row['start_ns'] / 1e9
        if low <= start < high:
            counts['attempts'] += 1
            counts[row['outcome']] += 1
            node = str(row['node'])
            nodes[node] = nodes.get(node, 0) + 1
            gap = max(gap, start - last)
            last = start
    return dict(counts, by_node=nodes, longest_without_start_s=max(gap, high - last))


class Reader(threading.Thread):
    """One request at a time, starting and stopping with the existing writers."""

    def __init__(self, writers, get, api, metric, tablets, *, gateway):
        super().__init__(daemon=True)
        self.writers = writers
        self.get = get
        self.api = api
        self.metric = metric
        self.tablets = tablets
        self.ingress = 'gateway' if gateway else 'direct'
        self.records = []
        self.cursor = 0
        self.first = {}
        self.latest = {}
        self.error = None
        self.ended = None

    def run(self):
        try:
            while not self.writers.stopped.is_set():
                self.probe()
                self.writers.stopped.wait(INTERVAL_S)
        except Exception as error:
            self.error = f'{type(error).__name__}: {error}'
        finally:
            self.ended = time.monotonic()

    def probe(self):
        # Each writer appends complete, immutable rows only after POST returns. Advance by
        # the snapshot length so rows appended concurrently are picked up next time.
        new = self.writers.raw[self.cursor:]
        self.cursor += len(new)
        for row in new:
            if row['status'] == 204:
                self.first.setdefault(row['writer'], row)
                self.latest[row['writer']] = row
        if not self.first:
            return

        # Alternate early history and recent acknowledgements, rotating through writers.
        # A writer never reuses a timestamp. Its next sample with the same labels is
        # TABLETS seconds later, outside this window, even while writes continue.
        index = len(self.records)
        writer = sorted(self.first)[(index // 2) % len(self.first)]
        sample = (self.first if index % 2 == 0 else self.latest)[writer]
        seq, stamp = sample['seq'], sample['timestamp_s']
        shard = seq % self.tablets
        labels = {'__name__': self.metric, 'w': str(writer), 's': str(shard)}
        expr = f'{self.metric}{{w="{writer}",s="{shard}"}}[1s]'
        path = self.api + '/query?' + urlencode({'query': expr, 'time': stamp})
        nodes = sorted(self.writers.ports.keys() - self.writers.avoided)
        node = nodes[index % len(nodes)]
        start = time.monotonic_ns()
        if sample['end_ns'] > start:
            raise RuntimeError('read precedes write acknowledgement')
        status, kind = None, 'error'
        try:
            status, body = self.get(self.writers.ports[node], path, timeout=TIMEOUT_S)
        except (TimeoutError, socket.timeout) as error:
            kind, body = 'timeout', str(error).encode()
        except (OSError, http.client.HTTPException) as error:
            body = f'{type(error).__name__}: {error}'.encode()
        end = time.monotonic_ns()
        if end - start >= TIMEOUT_S * 1_000_000_000:
            kind = 'timeout'
        elif status is not None:
            kind = outcome(status, body, labels, stamp, seq)
        self.records.append(dict(start_ns=start, end_ns=end, ingress=self.ingress, node=node,
                                 writer=writer, seq=seq, timestamp_s=stamp, ack_ns=sample['end_ns'],
                                 path=path, status=status, outcome=kind,
                                 body=body.decode(errors='replace')))

    def report(self, steps, windows):
        """Keep the original unrounded monotonic boundaries, including time between steps."""
        issues = []
        if self.error:
            issues.append(f'PromQL reader stopped: {self.error}')
        report = dict(ingress=self.ingress, interval_s=INTERVAL_S, timeout_s=TIMEOUT_S,
                      origin=self.writers.origin, ended=self.ended, steps=[], issues=issues)
        if self.ended is None:
            issues.append('PromQL reader did not start')
            return report
        overall = phase(self.records, self.writers.origin, self.ended)
        report['overall'] = overall
        if overall['ok'] != overall['attempts']:
            issues.append(f"PromQL {self.ingress}: {overall['attempts'] - overall['ok']} "
                          f"failed reads out of {overall['attempts']}")
        if not windows:
            issues.append('PromQL reader has no replacement windows')
            return report

        def required(name, low, high):
            counts = phase(self.records, low, high)
            if not counts['attempts']:
                issues.append(f'no PromQL reads {name}')
            return counts

        report['before'] = required('before replacement', self.writers.origin, windows[0][0])
        for i, (step, (removed, launched, ended, signaled)) in enumerate(zip(steps, windows)):
            name = f"in step {step['index']} (node {step['node']})"
            departure = required(f'{name} departure', removed, launched)
            departure['after_signal'] = required(f'{name} after SIGTERM', signaled, launched)
            item = {'index': step['index'], 'node': step['node'], 'departure': departure,
                    'return': required(f'{name} return', launched, ended)}
            if i + 1 < len(windows):
                item['between'] = phase(self.records, ended, windows[i + 1][0])
            report['steps'].append(item)
        report['after'] = required('after replacement', windows[-1][2], self.ended)
        return report
