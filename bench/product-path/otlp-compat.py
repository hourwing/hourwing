#!/usr/bin/env python3
"""OTLP metrics and exemplars, compared with Prometheus on byte-identical requests.

    otlp-compat.py HOURWING PROMETHEUS WORK [--timeout 60] [--collector OTELCOL]
                   [--collector-seconds 30]

The probe starts `HOURWING start --single-node` and a Prometheus with its OTLP receiver, remote
write receiver and exemplar storage enabled, sends every case below to both, gzip-compressed and
uncompressed, as OTLP/JSON, and compares what the two answer:

1. the series each server created and their sample values and timestamps (`/api/v1/series` and an
   instant query per series at the case's timestamp);
2. the exemplars at the case's timestamp (`/api/v1/query_exemplars`);
3. the HTTP status of each request and Hourwing's partial success, if any.

Prometheus serves `/api/v1/metadata` only for scraped targets, so the probe checks Hourwing's
metadata (type and unit per family) against the values Prometheus' translator assigns instead.

Cases cover gauges and sums with integer and double values, names with units and suffixes,
colliding and invalid attribute names, `job`, `instance` and `target_info` from resource
attributes, explicit and exponential histograms (scale above 8 included), summaries, points
without a recorded value, exemplars with trace context and filtered attributes, and delta
temporality. A Remote Write 1.0 request with an exemplar checks the remote write path.

With --collector, an OpenTelemetry Collector (0.167 or later) then runs for --collector-seconds
with two pipelines that both export through `otlp_http`, protobuf with gzip, to both servers:
its `host_metrics` receiver (gauges and sums, `job="hostmetrics"`), and its `prometheus`
receiver scraping Prometheus' own `/metrics` (counters, gauges, classic histograms and summaries,
`job="prometheus-self"`). The probe compares every sample of both jobs' series between the two
servers. On macOS the `host_metrics` receiver needs to run outside a sandbox.

WORK/otlp-compat.json holds the receipts. The exit status is nonzero when a case both servers
accept produces different series, samples or exemplars, when Hourwing refuses a request that
Prometheus accepts, when Hourwing's metadata differs from the expected types and units, or when
the Collector's series or samples differ or its export to Hourwing fails.
"""
import argparse
import gzip
import http.client
import json
import math
import shutil
import signal
import socket
import struct
import subprocess
import time
import urllib.parse
from pathlib import Path

from wire import field, snappy_literal, varint

# One second apart per case, recent enough for Prometheus' head block and out-of-order window.
BASE_S = int(time.time()) - 600
TRACE = '5b8efff798038103d269b633813fc60c'
SPAN = 'eee19b7ec3c1b174'
COLLECTOR_JOBS = ('hostmetrics', 'prometheus-self')
# (type, unit) per family, as Prometheus' translator derives them.
EXPECTED_METADATA = {
    'http_server_request_count_total': ['counter', ''],
    'process_cpu_time_seconds_total': ['counter', 'seconds'],
    'system_cpu_utilization_ratio': ['gauge', ''],
    'network_io_rate_bytes_per_second': ['gauge', 'bytes_per_second'],
    'queue_length': ['gauge', ''],
    'temperature_celsius': ['gauge', 'celsius'],
    'labels_test': ['gauge', ''],
    'http_server_duration_milliseconds': ['histogram', 'milliseconds'],
    'rpc_latency_seconds': ['histogram', 'seconds'],
    'gc_pause_milliseconds': ['summary', 'milliseconds'],
    'up_down': ['gauge', ''],
    'mixed_ok': ['gauge', ''],
    'target_info': ['gauge', ''],
}


def free_ports(count):
    socks = [socket.socket() for _ in range(count)]
    try:
        for sock in socks:
            sock.bind(('127.0.0.1', 0))
        return [sock.getsockname()[1] for sock in socks]
    finally:
        for sock in socks:
            sock.close()


def call(port, method, path, body=None, headers=None, timeout=10):
    conn = http.client.HTTPConnection('127.0.0.1', port, timeout=timeout)
    try:
        conn.request(method, path, body, headers or {})
        reply = conn.getresponse()
        return reply.status, reply.read()
    finally:
        conn.close()


def get_json(port, path, params):
    status, body = call(port, 'GET', f'{path}?{urllib.parse.urlencode(params, doseq=True)}')
    if status != 200:
        raise RuntimeError(f'GET {path} {params}: HTTP {status} {body[:300]!r}')
    return json.loads(body)


def ns(seconds):
    return str(seconds * 1_000_000_000)


def attr(key, value):
    if isinstance(value, bool):
        return {'key': key, 'value': {'boolValue': value}}
    if isinstance(value, int):
        return {'key': key, 'value': {'intValue': str(value)}}
    if isinstance(value, float):
        return {'key': key, 'value': {'doubleValue': value}}
    return {'key': key, 'value': {'stringValue': value}}


def request(resource, metrics):
    return {'resourceMetrics': [{
        'resource': {'attributes': [attr(k, v) for k, v in resource]},
        'scopeMetrics': [{'scope': {'name': 'probe', 'version': '1'}, 'metrics': metrics}],
    }]}


def number_point(t, value, attributes=(), exemplars=(), flags=0):
    point = {'timeUnixNano': ns(t), 'startTimeUnixNano': ns(t - 60),
             'attributes': [attr(k, v) for k, v in attributes]}
    if isinstance(value, int):
        point['asInt'] = str(value)
    else:
        point['asDouble'] = value
    if exemplars:
        point['exemplars'] = list(exemplars)
    if flags:
        point['flags'] = flags
    return point


def exemplar(t, value, trace=TRACE, span=SPAN, attributes=()):
    out = {'timeUnixNano': ns(t), 'asDouble': value,
           'filteredAttributes': [attr(k, v) for k, v in attributes]}
    if trace:
        out['traceId'] = trace
    if span:
        out['spanId'] = span
    return out


def cases():
    """(name, timestamp, OTLP request) for every case, one second apart."""
    out = []

    def case(name, resource, metrics_at):
        t = BASE_S + len(out)
        out.append((name, t, request(resource, metrics_at(t))))

    service = [('service.name', 'checkout'), ('service.namespace', 'shop'),
               ('service.instance.id', 'pod-7'), ('host.name', 'node-a'),
               ('cloud.region', 'eu-west-1'), ('replicas', 3)]
    case('counter_with_units_and_target_info', service, lambda t: [
        {'name': 'http.server.request.count', 'unit': '{request}', 'description': 'Requests.',
         'sum': {'aggregationTemporality': 2, 'isMonotonic': True,
                 'dataPoints': [number_point(t, 42, [('http.request.method', 'GET'),
                                                     ('http.response.status_code', 200)],
                                             [exemplar(t, 1.0)])]}},
        {'name': 'process.cpu.time', 'unit': 's',
         'sum': {'aggregationTemporality': 'AGGREGATION_TEMPORALITY_CUMULATIVE',
                 'isMonotonic': True, 'dataPoints': [number_point(t, 1.25)]}},
    ])
    case('gauges_ratio_bytes_and_per_unit', [('service.name', 'api')], lambda t: [
        {'name': 'system.cpu.utilization', 'unit': '1',
         'gauge': {'dataPoints': [number_point(t, 0.375, [('cpu', 0), ('state', 'user')])]}},
        {'name': 'network.io.rate', 'unit': 'By/s',
         'gauge': {'dataPoints': [number_point(t, 1024.5)]}},
        {'name': 'queue.length', 'unit': '{item}',
         'sum': {'aggregationTemporality': 2, 'isMonotonic': False,
                 'dataPoints': [number_point(t, -3)]}},
        {'name': 'temperature', 'unit': 'Cel',
         'gauge': {'dataPoints': [number_point(t, 21.5, [('room', 'a')]),
                                  number_point(t, 19.0, [('room', 'b')])]}},
    ])
    case('attribute_names_collide_and_sanitize', [('service.name', 'names')], lambda t: [
        {'name': 'labels.test', 'unit': '',
         'gauge': {'dataPoints': [number_point(t, 1, [
             ('a.b', 'dot'), ('a_b', 'underscore'), ('_private', 'p'), ('0day', 'd'),
             ('__reserved__', 'r'), ('k名', 'unicode'), ('empty', ''), ('flag', True),
             ('ratio', 0.5)])]}},
    ])
    case('explicit_histogram_with_exemplars', [('service.name', 'hist')], lambda t: [
        {'name': 'http.server.duration', 'unit': 'ms',
         'histogram': {'aggregationTemporality': 2, 'dataPoints': [{
             'timeUnixNano': ns(t), 'startTimeUnixNano': ns(t - 60),
             'attributes': [attr('route', '/api')],
             'count': '10', 'sum': 123.5, 'bucketCounts': ['2', '3', '4', '1'],
             'explicitBounds': [5.0, 25.0, 100.0],
             'exemplars': [exemplar(t, 3.0, attributes=[('user', 'u1')]),
                           exemplar(t, 60.0, trace='0af7651916cd43dd8448eb211c80319c',
                                    span='b7ad6b7169203331'),
                           exemplar(t, 500.0, span='')]}]}},
    ])
    case('exponential_histograms', [('service.name', 'exp')], lambda t: [
        {'name': 'rpc.latency', 'unit': 's',
         'exponentialHistogram': {'aggregationTemporality': 2, 'dataPoints': [
             {'timeUnixNano': ns(t), 'count': '9', 'sum': 4.5, 'scale': 3, 'zeroCount': '1',
              'positive': {'offset': -2, 'bucketCounts': ['1', '0', '2', '3']},
              'negative': {'offset': 1, 'bucketCounts': ['1', '1']},
              'attributes': [attr('fine', 'no')]},
             {'timeUnixNano': ns(t), 'count': '6', 'sum': 2.0, 'scale': 11, 'zeroCount': '0',
              'positive': {'offset': 5, 'bucketCounts': ['1', '1', '1', '1', '1', '1']},
              'attributes': [attr('fine', 'yes')]}]}},
    ])
    case('summary', [('service.name', 'sum')], lambda t: [
        {'name': 'gc.pause', 'unit': 'ms',
         'summary': {'dataPoints': [{
             'timeUnixNano': ns(t), 'count': '4', 'sum': 12.5,
             'quantileValues': [{'quantile': 0.5, 'value': 2.0},
                                {'quantile': 0.99, 'value': 9.5}]}]}},
    ])
    case('no_recorded_value', [('service.name', 'stale')], lambda t: [
        {'name': 'up.down', 'unit': '',
         'gauge': {'dataPoints': [number_point(t, 1, flags=1)]}},
    ])
    case('delta_sum', [('service.name', 'delta')], lambda t: [
        {'name': 'delta.requests', 'unit': '',
         'sum': {'aggregationTemporality': 1, 'isMonotonic': True,
                 'dataPoints': [number_point(t, 5)]}},
    ])
    case('delta_next_to_cumulative', [('service.name', 'mixed')], lambda t: [
        {'name': 'mixed.delta', 'unit': '',
         'sum': {'aggregationTemporality': 1, 'isMonotonic': True,
                 'dataPoints': [number_point(t, 5)]}},
        {'name': 'mixed.ok', 'unit': '',
         'gauge': {'dataPoints': [number_point(t, 7)]}},
    ])
    return out


def remote_write_with_exemplar(t):
    labels = {'__name__': 'rw_exemplar_probe', 'job': 'rw'}
    series = bytearray()
    for key, val in sorted(labels.items()):
        series += field(1, field(1, key.encode()) + field(2, val.encode()))
    series += field(2, b'\x09' + struct.pack('<d', 2.5) + b'\x10' + varint(t * 1000))
    exemplar_body = (field(1, field(1, b'trace_id') + field(2, TRACE.encode()))
                     + b'\x11' + struct.pack('<d', 2.5) + b'\x18' + varint(t * 1000))
    series += field(3, exemplar_body)
    return snappy_literal(bytes(field(1, bytes(series))))


class Server:
    def __init__(self, name, argv, work, port):
        self.name, self.argv, self.port = name, argv, port
        work.mkdir(parents=True, exist_ok=True)
        self.work = work
        self.log = work / f'{name}.log'
        self.proc = None

    def start(self, timeout):
        with self.log.open('ab') as log:
            self.proc = subprocess.Popen(self.argv, cwd=self.work, stdout=log,
                                         stderr=subprocess.STDOUT)
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(f'{self.name} exited: {self.log.read_text()[-800:]}')
            try:
                if call(self.port, 'GET', '/-/ready', timeout=2)[0] == 200:
                    return
            except OSError:
                pass
            time.sleep(0.05)
        raise RuntimeError(f'{self.name} not ready: {self.log.read_text()[-800:]}')

    def stop(self):
        if self.proc and self.proc.poll() is None:
            self.proc.send_signal(signal.SIGTERM)
            try:
                self.proc.wait(30)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()


def send(port, body, compress):
    headers = {'Content-Type': 'application/json'}
    if compress:
        body = gzip.compress(body)
        headers['Content-Encoding'] = 'gzip'
    status, reply = call(port, 'POST', '/api/v1/otlp/v1/metrics', body, headers)
    return status, reply.decode(errors='replace')[:400]


def canonical_value(text):
    """Compares values numerically and treats every NaN alike."""
    value = float(text)
    return 'NaN' if math.isnan(value) else repr(value)


def observe(port, t):
    """Series with their value at timestamp t, and the exemplars at t."""
    window = {'start': t - 1, 'end': t + 1}
    series = get_json(port, '/api/v1/series', {'match[]': '{__name__=~".+"}', **window})['data']
    rows = {}
    for labels in series:
        selector = '{' + ','.join(f'{k}={json.dumps(v)}' for k, v in sorted(labels.items())) + '}'
        result = get_json(port, '/api/v1/query', {'query': f'last_over_time({selector}[1s])',
                                                    'time': t})['data']['result']
        values = []
        for r in result:
            if 'value' in r:
                values.append(canonical_value(r['value'][1]))
            elif 'histogram' in r:
                h = r['histogram'][1]
                buckets = [(b[0], b[1], b[2], canonical_value(b[3])) for b in h.get('buckets', [])]
                values.append({'count': canonical_value(h['count']),
                               'sum': canonical_value(h['sum']), 'buckets': buckets})
        key = json.dumps(dict(sorted(labels.items())), sort_keys=True)
        rows[key] = values
    exemplars = get_json(port, '/api/v1/query_exemplars',
                         {'query': '{__name__=~".+"}', 'start': t, 'end': t})['data'] or []
    ex = sorted(json.dumps({'series': dict(sorted(e['seriesLabels'].items())),
                            'exemplars': [{'labels': dict(sorted(x['labels'].items())),
                                           'value': canonical_value(x['value']),
                                           'timestamp': x['timestamp']}
                                          for x in e['exemplars']]}, sort_keys=True)
                for e in exemplars)
    return {'series': rows, 'exemplars': [json.loads(x) for x in ex]}


def metadata(port):
    data = get_json(port, '/api/v1/metadata', {})['data'] or {}
    return {family: [[e['type'], e['unit']] for e in entries] for family, entries in data.items()}


COLLECTOR_CONFIG = """\
receivers:
  host_metrics:
    collection_interval: 2s
    scrapers:
      load: {{}}
      memory: {{}}
      network: {{}}
      filesystem: {{}}
      paging: {{}}
  prometheus:
    config:
      scrape_configs:
        - job_name: prometheus-self
          scrape_interval: 2s
          static_configs:
            - targets: ['127.0.0.1:{prometheus}']
processors:
  resource_detection:
    detectors: [env]
exporters:
  otlp_http/hourwing:
    metrics_endpoint: http://127.0.0.1:{hourwing}/api/v1/otlp/v1/metrics
    compression: gzip
  otlp_http/prometheus:
    metrics_endpoint: http://127.0.0.1:{prometheus}/api/v1/otlp/v1/metrics
    compression: gzip
service:
  telemetry:
    metrics:
      level: none
  pipelines:
    metrics/host:
      receivers: [host_metrics]
      processors: [resource_detection]
      exporters: [otlp_http/hourwing, otlp_http/prometheus]
    metrics/scrape:
      receivers: [prometheus]
      exporters: [otlp_http/hourwing, otlp_http/prometheus]
"""


def collector_samples(port, start, end):
    """Every raw sample of the Collector's series, keyed by labels."""
    jobs = '|'.join(COLLECTOR_JOBS)
    series = get_json(port, '/api/v1/series', {'match[]': f'{{job=~"{jobs}"}}',
                                                 'start': start, 'end': end})['data']
    out = {json.dumps(dict(sorted(labels.items())), sort_keys=True): [] for labels in series}
    window = max(1, int(end - start) + 1)
    for job in COLLECTOR_JOBS:
        result = get_json(port, '/api/v1/query', {'query': f'{{job="{job}"}}[{window}s]',
                                                    'time': end})['data']['result']
        for r in result:
            values = [[v[0], canonical_value(v[1])] for v in r.get('values', [])]
            values += [[h[0], json.dumps(h[1], sort_keys=True)] for h in r.get('histograms', [])]
            out[json.dumps(dict(sorted(r['metric'].items())), sort_keys=True)] = sorted(values)
    return out


def run_collector(binary, work, hw_port, prom_port, seconds):
    config = work / 'otelcol.yaml'
    config.write_text(COLLECTOR_CONFIG.format(hourwing=hw_port, prometheus=prom_port))
    log = work / 'otelcol.log'
    env = {'OTEL_RESOURCE_ATTRIBUTES': 'service.name=hostmetrics,service.instance.id=probe,'
                                       'deployment.environment=test',
           'PATH': '/usr/bin:/bin:/usr/sbin:/sbin'}
    start = time.time()
    with log.open('ab') as out:
        proc = subprocess.Popen([str(binary), f'--config={config}'], cwd=work, env=env,
                                stdout=out, stderr=subprocess.STDOUT)
    try:
        time.sleep(seconds)
        if proc.poll() is not None:
            raise RuntimeError(f'collector exited: {log.read_text()[-800:]}')
    finally:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(30)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
    time.sleep(2)
    end = time.time()
    observed = {'prometheus': collector_samples(prom_port, start - 5, end),
                'hourwing': collector_samples(hw_port, start - 5, end)}
    keys = set(observed['prometheus']) | set(observed['hourwing'])
    differences = [{'series': k, 'prometheus': observed['prometheus'].get(k),
                    'hourwing': observed['hourwing'].get(k)}
                   for k in sorted(keys) if observed['prometheus'].get(k) != observed['hourwing'].get(k)]
    names = sorted({json.loads(k)['__name__'] for k in observed['hourwing']})
    problems = [line for line in log.read_text(errors='replace').splitlines()
                if '\terror\t' in line or '\twarn\t' in line]
    exporter = [line for line in problems if '"otelcol.component.kind": "exporter"' in line]
    return {'seconds': seconds,
            'series': {side: len(v) for side, v in observed.items()},
            'series_by_job': {side: {job: sum(json.loads(k).get('job') == job for k in v)
                                     for job in COLLECTOR_JOBS}
                              for side, v in observed.items()},
            'samples': {side: sum(len(s) for s in v.values()) for side, v in observed.items()},
            'metric_names': names,
            'hourwing_exporter_errors': [line for line in exporter
                                         if '"otlp_http/hourwing"' in line][:20],
            'prometheus_exporter_errors': [line for line in exporter
                                           if '"otlp_http/prometheus"' in line][:20],
            'other_collector_errors': [line for line in problems if line not in exporter][:20],
            'differences': differences[:50], 'difference_count': len(differences)}


def diff(a, b):
    out = []
    for key in sorted(set(a['series']) | set(b['series'])):
        if a['series'].get(key) != b['series'].get(key):
            out.append({'series': key, 'prometheus': a['series'].get(key),
                        'hourwing': b['series'].get(key)})
    if a['exemplars'] != b['exemplars']:
        out.append({'exemplars': True, 'prometheus': a['exemplars'],
                    'hourwing': b['exemplars']})
    return out


def describe(binary, flag):
    try:
        return subprocess.run([str(binary), flag], capture_output=True, text=True,
                              timeout=10).stdout.splitlines()[0]
    except (OSError, IndexError, subprocess.SubprocessError):
        return None


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('hourwing', type=Path)
    parser.add_argument('prometheus', type=Path)
    parser.add_argument('work', type=Path)
    parser.add_argument('--timeout', type=float, default=60)
    parser.add_argument('--collector', type=Path)
    parser.add_argument('--collector-seconds', type=float, default=30)
    args = parser.parse_args()
    if args.work.exists():
        shutil.rmtree(args.work)
    args.work.mkdir(parents=True)

    hw_port, hw_peer, prom_port = free_ports(3)
    hourwing = Server('hourwing', [str(args.hourwing.resolve()), 'start', '--single-node',
                                   '--dir', 'data', '--listen', f'127.0.0.1:{hw_port}',
                                   '--peer', f'127.0.0.1:{hw_peer}', '--tablet-count', '4'],
                      args.work / 'hourwing', hw_port)
    config = args.work / 'prometheus' / 'prometheus.yml'
    config.parent.mkdir(parents=True)
    config.write_text('global: {}\nstorage:\n  tsdb:\n    out_of_order_time_window: 1h\n'
                      '  exemplars:\n    max_exemplars: 100000\n')
    prometheus = Server('prometheus', [str(args.prometheus.resolve()),
                                       f'--config.file={config}',
                                       f'--storage.tsdb.path={args.work / "prometheus" / "data"}',
                                       f'--web.listen-address=127.0.0.1:{prom_port}',
                                       '--web.enable-otlp-receiver',
                                       '--web.enable-remote-write-receiver',
                                       '--enable-feature=exemplar-storage'],
                        args.work / 'prometheus', prom_port)
    receipt = {'versions': {'hourwing': describe(args.hourwing, '--version'),
                            'prometheus': describe(args.prometheus, '--version')},
               'cases': []}
    failures = []
    try:
        hourwing.start(args.timeout)
        prometheus.start(args.timeout)
        all_cases = cases()
        for name, t, body in all_cases:
            raw = json.dumps(body).encode()
            entry = {'case': name, 'timestamp': t, 'statuses': {}}
            for compress in (False, True):
                encoding = 'gzip' if compress else 'identity'
                entry['statuses'][encoding] = {
                    'prometheus': send(prom_port, raw, compress),
                    'hourwing': send(hw_port, raw, compress),
                }
            receipt['cases'].append(entry)
        rw_t = BASE_S + len(all_cases)
        rw = remote_write_with_exemplar(rw_t)
        headers = {'Content-Encoding': 'snappy', 'Content-Type': 'application/x-protobuf'}
        receipt['remote_write'] = {
            'prometheus': call(prom_port, 'POST', '/api/v1/write', rw, headers)[0],
            'hourwing': call(hw_port, 'POST', '/api/v1/write', rw, headers)[0],
        }
        time.sleep(1)
        for entry in receipt['cases']:
            observed = {'prometheus': observe(prom_port, entry['timestamp']),
                        'hourwing': observe(hw_port, entry['timestamp'])}
            entry['observed'] = observed
            statuses = entry['statuses']['identity']
            prom_ok = statuses['prometheus'][0] // 100 == 2
            hw_ok = statuses['hourwing'][0] // 100 == 2
            entry['differences'] = diff(observed['prometheus'], observed['hourwing'])
            entry['partial_success'] = (statuses['hourwing'][1]
                                        if 'partialSuccess' in statuses['hourwing'][1] else None)
            if prom_ok and not hw_ok:
                failures.append(f"{entry['case']}: Hourwing refused what Prometheus accepted")
            elif prom_ok and entry['differences']:
                failures.append(f"{entry['case']}: {len(entry['differences'])} differences")
        rw_observed = {'prometheus': observe(prom_port, rw_t), 'hourwing': observe(hw_port, rw_t)}
        receipt['remote_write']['observed'] = rw_observed
        receipt['remote_write']['differences'] = diff(rw_observed['prometheus'],
                                                      rw_observed['hourwing'])
        if receipt['remote_write']['differences']:
            failures.append('remote write exemplar differs')
        expected = {family: [unit] for family, unit in EXPECTED_METADATA.items()}
        receipt['metadata'] = {'prometheus': metadata(prom_port),
                               'hourwing': metadata(hw_port), 'expected': expected}
        if receipt['metadata']['hourwing'] != expected:
            failures.append('Hourwing metadata differs from the translator')
        if args.collector:
            receipt['versions']['collector'] = describe(args.collector, '--version')
            collector = run_collector(args.collector.resolve(), args.work, hw_port, prom_port,
                                      args.collector_seconds)
            receipt['collector'] = collector
            if (collector['difference_count'] or collector['hourwing_exporter_errors']
                    or not all(collector['series_by_job']['hourwing'].values())):
                failures.append(f"collector: {collector['difference_count']} series differ, "
                                f"{len(collector['hourwing_exporter_errors'])} export errors, "
                                f"Hourwing series per job {collector['series_by_job']['hourwing']}")
    except Exception as error:  # noqa: BLE001 - recorded in the receipt
        failures.append(f'{type(error).__name__}: {error}')
    finally:
        hourwing.stop()
        prometheus.stop()
    receipt['failures'] = failures
    (args.work / 'otlp-compat.json').write_text(json.dumps(receipt, indent=1) + '\n')
    for entry in receipt['cases']:
        codes = {enc: (s['prometheus'][0], s['hourwing'][0])
                 for enc, s in entry['statuses'].items()}
        series = len([v for v in entry.get('observed', {}).get('hourwing', {})
                      .get('series', {}).values() if v])
        print(f"{entry['case']:40} status(prometheus, hourwing)={codes} series={series} "
              f"differences={len(entry.get('differences', []))}")
    if 'collector' in receipt:
        c = receipt['collector']
        print(f"collector: series={c['series_by_job']} samples={c['samples']} "
              f"differences={c['difference_count']} "
              f"export_errors(hourwing, prometheus)=({len(c['hourwing_exporter_errors'])}, "
              f"{len(c['prometheus_exporter_errors'])}) other={len(c['other_collector_errors'])}")
    print(json.dumps({'failures': failures}, indent=1))
    return 1 if failures else 0


if __name__ == '__main__':
    raise SystemExit(main())
