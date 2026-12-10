"""Read Linux process resources and the product lock histogram."""

from pathlib import Path
import re

from cluster import require

METRIC = re.compile(r'^([a-zA-Z_:][a-zA-Z_:0-9]*(?:\{.*\})?)\s+(\S+)(?:\s+\d+)?$')
POOL_LOCK_BOUNDS_US = tuple(step * 10**decade for decade in range(6) for step in (1, 2, 5)) + (1_000_000,)


def file_text(path):
    try:
        return path.read_text()
    except OSError:
        return None


def usage(pid):
    root = Path('/proc') / str(pid)
    raw = (root / 'status').read_text()
    sizes = {}
    for name in ('VmRSS', 'VmHWM', 'RssAnon', 'RssFile', 'VmSwap', 'Threads'):
        match = re.search(rf'(?m)^{name}:\s+(\d+)\s*(kB)?', raw)
        if match:
            sizes[name] = int(match[1]) * (1024 if match[2] else 1)
    return {'pid': pid, 'proc_status': raw, **sizes, 'stat': (root / 'stat').read_text(),
            'io': file_text(root / 'io')}


def parse_metrics(raw):
    results = {}
    for line in raw.splitlines():
        match = METRIC.fullmatch(line)
        if match:
            try:
                value = float(match[2])
            except ValueError:
                continue
            require(match[1] not in results, f'duplicate metric series: {match[1]}')
            results[match[1]] = value
    return results
