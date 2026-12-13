#!/usr/bin/env python3
"""On-disk bytes per sample of Hourwing and VictoriaMetrics on the same real scrape data.

    disk-bytes.py HOURWING VM_BIN WORK [--node-exporter BIN] [--target HOST:PORT ...]
                  [--duration S] [--interval DUR] [--count-window S] [--settle-timeout S]
                  [--memory-mib MIB]

VM_BIN is a directory with `vmstorage-prod`, `vminsert-prod` and `vmselect-prod` from the
VictoriaMetrics cluster release and `vmagent-prod` from the vmutils release.

The probe starts, in WORK, a loopback Hourwing cluster of three storage processes with 32 tablets
and RF=2, and a VictoriaMetrics cluster of three vmstorage nodes behind vminsert with
`-replicationFactor=2` and vmselect. One vmagent scrapes real targets every --interval (default
15s) and remote-writes every sample to both: node_exporter when --node-exporter is given, the
`/metrics` of every Hourwing and VictoriaMetrics process in the test, vmagent itself and each
--target. vmagent sends no staleness markers, so both systems receive the same samples.

Every minute it records each system's disk use. After --duration seconds (default 4 hours) it
waits until vmagent has delivered everything and stops it. It counts the samples of the run in
both systems with `count_over_time` over consecutive --count-window windows (default 900 s, which
keeps each Hourwing query under its point budget) and once more over the whole run in
VictoriaMetrics, and lists the series of the run in both with `/api/v1/series`. It waits until
the windowed counts and the series agree. Then it lets each system finish its own background
work: Hourwing until no compaction ran for 30 seconds and nothing is staged, VictoriaMetrics until
no merge is active. It measures both, asks every vmstorage node for a forced merge, and measures
VictoriaMetrics again.

Disk use is the space allocated to every file under each process's data directory, by category:
Hourwing parts, WAL, series catalog and manifest (`catalog`), control-plane state and other
files; VictoriaMetrics data parts (`data/small`, `data/big`), the index (`data/indexdb`), caches
and other files. vmstorage writes its caches only when it stops, after the measurements. Bytes
per sample divide by the samples written once; both systems keep two copies, and `per_copy`
halves the figure. WORK/disk-bytes.json holds the
settings, the versions, the timeline, the counts and both measurements. The exit status is
nonzero when the counts disagree or a step fails. All processes share one host, disk and kernel.
"""
import argparse
import importlib.util
import json
import math
import os
import signal
import subprocess
import sys
import time
from collections import defaultdict
from pathlib import Path
from urllib.parse import urlencode

BENCH = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('latency', BENCH / 'query-latency.py')
ql = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ql)

TABLETS = 32
ROUTE = '/r/large'
QUIET_S = 30


def hourwing_category(name):
    if name.endswith('.part') and name[:3] in ('l0-', 'l1-'):
        return 'parts'
    if name.startswith('wal-') and name.endswith('.log'):
        return 'wal'
    if name.startswith('catalog-') or name.startswith('MANIFEST'):
        return 'catalog'
    if name.startswith('raft'):
        return 'control_plane'
    return 'other'


def vm_category(relative):
    parts = relative.parts
    if parts[:2] == ('data', 'indexdb'):
        return 'index'
    if parts[:1] == ('data',):
        return 'data'
    if parts[:1] == ('cache',):
        return 'cache'
    return 'other'


def usage(roots, categorize):
    """Allocated and apparent bytes and files per category under `roots`."""
    found = defaultdict(lambda: {'allocated': 0, 'apparent': 0, 'files': 0})
    for root in roots:
        for directory, _, files in os.walk(root):
            for name in files:
                path = Path(directory) / name
                try:
                    stat = path.lstat()
                except FileNotFoundError:
                    continue
                entry = found[categorize(path.relative_to(root), name)]
                entry['allocated'] += stat.st_blocks * 512
                entry['apparent'] += stat.st_size
                entry['files'] += 1
    total = {key: sum(entry[key] for entry in found.values())
             for key in ('allocated', 'apparent', 'files')}
    return {'total': total, 'categories': dict(sorted(found.items()))}


def per_sample(measured, samples):
    """Allocated bytes per sample in total, per copy and per category."""
    if not samples:
        return None
    total = measured['total']['allocated'] / samples
    return {'total': round(total, 4), 'per_copy': round(total / 2, 4),
            'categories': {name: round(entry['allocated'] / samples, 4)
                           for name, entry in measured['categories'].items()}}


def scrape_config(interval, jobs):
    lines = ['global:', f'  scrape_interval: {interval}', 'scrape_configs:']
    for job, targets in jobs.items():
        if targets:
            lines += [f'  - job_name: {job}', '    static_configs:',
                      '      - targets: [' + ', '.join(f"'{t}'" for t in targets) + ']']
    return '\n'.join(lines) + '\n'


def instant(port, path, query, at):
    """The single value of an instant query, or None when the result is empty."""
    code, body = ql.get(port, f'{path}?' + urlencode({'query': query, 'time': f'{at:.3f}'}),
                        timeout=600)
    if code != 200:
        raise RuntimeError(f'query {query!r} returned {code}: {body[:200]!r}')
    result = json.loads(body)['data']['result']
    return float(result[0]['value'][1]) if result else None


def windows(start, end, width):
    """Ends of consecutive `width`-second windows that cover (start, end] and end at `end`."""
    count = max(1, math.ceil((end - start) / width))
    return [end - k * width for k in range(count)][::-1]


def windowed_count(port, path, selector, start, end, width):
    return sum(instant(port, path, f'sum(count_over_time({selector}[{int(width)}s]))', at) or 0
               for at in windows(start, end, width))


def series(port, path, selector, start, end):
    """The label sets of every series with samples in [start, end]."""
    query = urlencode({'match[]': selector, 'start': f'{start:.3f}', 'end': f'{end:.3f}'})
    code, body = ql.get(port, f'{path}?{query}', timeout=600)
    if code != 200:
        raise RuntimeError(f'series {selector!r} returned {code}: {body[:200]!r}')
    return {tuple(sorted(labels.items())) for labels in json.loads(body)['data']}


def metric_sum(port, prefix, path='/metrics'):
    code, body = ql.get(port, path, timeout=10)
    if code != 200:
        raise RuntimeError(f'{path} on {port} returned {code}')
    total = 0.0
    for line in body.decode().splitlines():
        if line.startswith(prefix) and not line.startswith('#'):
            total += float(line.rpartition(' ')[2])
    return total


class Processes:
    def __init__(self, logs):
        self.logs, self.procs = logs, {}

    def start(self, name, cmd):
        with open(self.logs / f'{name}.log', 'ab') as log:
            self.procs[name] = subprocess.Popen([str(c) for c in cmd], stdin=subprocess.DEVNULL,
                                                stdout=log, stderr=log)

    def stop(self, name, timeout=60):
        proc = self.procs.pop(name)
        proc.send_signal(signal.SIGTERM)
        try:
            return proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            proc.kill()
            return proc.wait()

    def stop_all(self):
        return {name: self.stop(name) for name in list(self.procs)}


def wait_http(port, path, timeout=60):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if ql.get(port, path, timeout=2)[0] == 200:
                return
        except OSError:
            pass
        time.sleep(0.5)
    raise RuntimeError(f'127.0.0.1:{port}{path} did not answer')


def version(binary, flag='-version'):
    out = subprocess.run([str(binary), flag], capture_output=True, text=True, timeout=10)
    return (out.stdout or out.stderr).strip().splitlines()[0]


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('hourwing', type=Path)
    parser.add_argument('vm_bin', type=Path)
    parser.add_argument('work', type=Path)
    parser.add_argument('--node-exporter', type=Path)
    parser.add_argument('--target', action='append', default=[],
                        help='another HOST:PORT to scrape (repeatable)')
    parser.add_argument('--duration', type=float, default=4 * 3600.0)
    parser.add_argument('--interval', default='15s')
    parser.add_argument('--count-window', type=float, default=900.0)
    parser.add_argument('--settle-timeout', type=float, default=1200.0)
    parser.add_argument('--memory-mib', type=int, default=1024)
    args = parser.parse_args()
    work = args.work.resolve()
    if work.exists() and any(work.iterdir()):
        sys.exit(f'{work} must be empty or absent')
    (work / 'logs').mkdir(parents=True)
    vm = args.vm_bin.resolve()
    binaries = {name: vm / f'{name}-prod' for name in ('vmstorage', 'vminsert', 'vmselect',
                                                       'vmagent')}
    result = {'settings': {'duration_s': args.duration, 'interval': args.interval,
                           'count_window_s': args.count_window, 'tablets': TABLETS,
                           'replication_factor': 2, 'memory_mib': args.memory_mib},
              'versions': {'hourwing': version(args.hourwing, '--version'),
                           **{name: version(path) for name, path in binaries.items()}},
              'timeline': []}
    if args.node_exporter:
        result['versions']['node_exporter'] = version(args.node_exporter, '--version')

    ql.Cluster.create(work, route_key_shared_k={'large': TABLETS})
    cluster = ql.Cluster(work, args.hourwing.resolve(), 2,
                         server_args=('--memory-budget-mib', str(args.memory_mib)))
    procs = Processes(work / 'logs')
    ports = ql.free_ports(13)
    storage = [{'http': ports[3 * k], 'insert': ports[3 * k + 1], 'select': ports[3 * k + 2]}
               for k in range(3)]
    vminsert, vmselect, vmagent, node_exporter = ports[9:13]
    hourwing_dirs = [work / f'data-{node}' for node in sorted(cluster.http)]
    vm_dirs = [work / 'vm' / f'storage-{k + 1}' for k in range(3)]
    hourwing_port = cluster.http[min(cluster.http)]
    hw_api, vm_api = f'{ROUTE}/api/v1', '/select/0/prometheus/api/v1'
    hw_all, vm_all = '{__name__=~".+"}', '{__name__!=""}'
    started = None
    try:
        cluster.start(True, 'boot')
        for k, node in enumerate(storage):
            procs.start(f'vmstorage-{k + 1}', [
                binaries['vmstorage'], f'-storageDataPath={vm_dirs[k]}',
                f"-httpListenAddr=127.0.0.1:{node['http']}",
                f"-vminsertAddr=127.0.0.1:{node['insert']}",
                f"-vmselectAddr=127.0.0.1:{node['select']}", '-retentionPeriod=10y',
                '-loggerLevel=WARN'])
        inserts = ','.join(f"127.0.0.1:{node['insert']}" for node in storage)
        selects = ','.join(f"127.0.0.1:{node['select']}" for node in storage)
        procs.start('vminsert', [binaries['vminsert'], f'-httpListenAddr=127.0.0.1:{vminsert}',
                                 f'-storageNode={inserts}', '-replicationFactor=2',
                                 '-loggerLevel=WARN'])
        procs.start('vmselect', [binaries['vmselect'], f'-httpListenAddr=127.0.0.1:{vmselect}',
                                 f'-storageNode={selects}', '-replicationFactor=2',
                                 '-dedup.minScrapeInterval=1ms',
                                 f"-cacheDataPath={work / 'vm' / 'select-cache'}",
                                 '-loggerLevel=WARN'])
        for port in [node['http'] for node in storage] + [vminsert, vmselect]:
            wait_http(port, '/health')
        jobs = {'hourwing': [f'127.0.0.1:{port}' for port in sorted(cluster.http.values())],
                'victoriametrics': [f"127.0.0.1:{node['http']}" for node in storage]
                + [f'127.0.0.1:{vminsert}', f'127.0.0.1:{vmselect}'],
                'vmagent': [f'127.0.0.1:{vmagent}'], 'extra': args.target}
        if args.node_exporter:
            procs.start('node_exporter', [args.node_exporter,
                                          f'--web.listen-address=127.0.0.1:{node_exporter}'])
            wait_http(node_exporter, '/metrics')
            jobs['node'] = [f'127.0.0.1:{node_exporter}']
        (work / 'scrape.yml').write_text(scrape_config(args.interval, jobs))
        procs.start('vmagent', [
            binaries['vmagent'], f"-promscrape.config={work / 'scrape.yml'}",
            f'-remoteWrite.url=http://127.0.0.1:{hourwing_port}{ROUTE}/api/v1/write',
            f'-remoteWrite.url=http://127.0.0.1:{vminsert}/insert/0/prometheus/api/v1/write',
            '-remoteWrite.forcePromProto=true,false',
            f"-remoteWrite.tmpDataPath={work / 'vmagent-queue'}",
            f'-httpListenAddr=127.0.0.1:{vmagent}', '-promscrape.noStaleMarkers',
            '-loggerLevel=WARN'])
        wait_http(vmagent, '/health')
        started = time.time()
        deadline = time.monotonic() + args.duration
        while time.monotonic() < deadline:
            time.sleep(min(60.0, max(0.0, deadline - time.monotonic())))
            result['timeline'].append({
                't_s': round(time.time() - started, 1),
                'hourwing': usage(hourwing_dirs, lambda rel, name: hourwing_category(name)),
                'victoriametrics': usage(vm_dirs, lambda rel, name: vm_category(rel)),
                'rows_sent': metric_sum(vmagent, 'vmagent_remotewrite_block_size_rows_sum')})
            print(json.dumps({k: (v['total']['allocated'] if isinstance(v, dict) else v)
                              for k, v in result['timeline'][-1].items()}), flush=True)

        drained = time.monotonic() + 300
        while metric_sum(vmagent, 'vmagent_remotewrite_pending_data_bytes') > 0:
            if time.monotonic() > drained:
                raise RuntimeError('vmagent did not drain its queues')
            time.sleep(2)
        result['vmagent'] = {
            'rows_sent': metric_sum(vmagent, 'vmagent_remotewrite_block_size_rows_sum'),
            'requests': metric_sum(vmagent, 'vmagent_remotewrite_requests_total'),
            'retries': metric_sum(vmagent, 'vmagent_remotewrite_retries_count_total'),
            'dropped': metric_sum(vmagent, 'vmagent_remotewrite_packets_dropped_total')}
        result['vmagent']['exit'] = procs.stop('vmagent')
        ended = time.time()
        low, high = started - 60, ended + 30
        time.sleep(35)
        deadline_counts = time.monotonic() + 600
        while True:
            hw_series = series(hourwing_port, f'{hw_api}/series', hw_all, low, high)
            vm_series = series(vmselect, f'{vm_api}/series', vm_all, low, high)
            counts = {
                'hourwing_samples': windowed_count(hourwing_port, f'{hw_api}/query', hw_all, low,
                                                   high, args.count_window),
                'vm_samples': windowed_count(vmselect, f'{vm_api}/query', vm_all, low, high,
                                             args.count_window),
                'hourwing_series': len(hw_series), 'vm_series': len(vm_series),
                'series_only_in_hourwing': len(hw_series - vm_series),
                'series_only_in_vm': len(vm_series - hw_series)}
            counts['equal'] = (counts['hourwing_samples'] == counts['vm_samples']
                               and hw_series == vm_series)
            if counts['equal'] or time.monotonic() > deadline_counts:
                break
            time.sleep(15)
        counts['vm_samples_whole_run'] = instant(
            vmselect, f'{vm_api}/query', f'sum(count_over_time({vm_all}[{int(high - low)}s]))',
            high)
        jobs_seen = defaultdict(int)
        for labels in vm_series:
            jobs_seen[dict(labels).get('job', '')] += 1
        counts['series_by_job'] = dict(sorted(jobs_seen.items()))
        result['counts'] = counts
        samples = counts['vm_samples_whole_run']

        try:
            result['hourwing_settle'] = cluster.settle(quiet_s=QUIET_S,
                                                       timeout_s=args.settle_timeout)
        except RuntimeError as error:
            result['hourwing_settle'] = {'error': str(error)}
        for node in storage:
            ql.get(node['http'], '/internal/force_flush', timeout=120)
        quiet_since, merge_deadline = time.monotonic(), time.monotonic() + args.settle_timeout
        while time.monotonic() < merge_deadline:
            if sum(metric_sum(node['http'], 'vm_active_merges') for node in storage) > 0:
                quiet_since = time.monotonic()
            elif time.monotonic() - quiet_since >= QUIET_S:
                break
            time.sleep(2)
        settled = {
            'hourwing': usage(hourwing_dirs, lambda rel, name: hourwing_category(name)),
            'victoriametrics': usage(vm_dirs, lambda rel, name: vm_category(rel))}
        for node in storage:
            ql.get(node['http'], '/internal/force_merge', timeout=3600)
        quiet_since = time.monotonic()
        while time.monotonic() - quiet_since < QUIET_S:
            if sum(metric_sum(node['http'], 'vm_active_merges') for node in storage) > 0:
                quiet_since = time.monotonic()
            time.sleep(2)
        merged = usage(vm_dirs, lambda rel, name: vm_category(rel))
        result['measured'] = {
            'settled': settled, 'vm_after_force_merge': merged,
            'bytes_per_sample': {
                'hourwing': per_sample(settled['hourwing'], samples),
                'victoriametrics': per_sample(settled['victoriametrics'], samples),
                'victoriametrics_after_force_merge': per_sample(merged, samples)}}
    except Exception as error:
        result['error'] = f'{type(error).__name__}: {error}'
    finally:
        result['exits'] = procs.stop_all()
        try:
            cluster.stop()
        except (OSError, RuntimeError) as error:
            result['hourwing_stop_error'] = str(error)
    (work / 'disk-bytes.json').write_text(json.dumps(result, indent=1))
    summary = {key: result.get(key) for key in ('counts', 'error')}
    summary['bytes_per_sample'] = result.get('measured', {}).get('bytes_per_sample')
    print(json.dumps(summary, indent=1))
    if result.get('error') or not result.get('counts', {}).get('equal'):
        sys.exit(1)


if __name__ == '__main__':
    main()
