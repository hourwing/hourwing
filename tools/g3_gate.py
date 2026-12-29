#!/usr/bin/env python3
"""Judge M1-G3 shared WAL benchmark receipts against the confirmed gate thresholds.

Usage: python3 -B tools/g3_gate.py [--require-concurrency 1,8] RECEIPT.json [RECEIPT.json ...]

With --require-concurrency, each receipt must declare exactly the requested levels and
include one baseline, both shared WALs and both references at each level. This checks
matrix coverage only. Run count, build identity and raw rounds are verified separately.

Each receipt comes from engine/crates/hourwing-tablet-store/examples/shared_wal_bench.rs and
already holds the median of its measured rounds. For every concurrency in the receipt,
shared_wal_16_coalesced and shared_wal_32_coalesced are compared with 1_tablet_baseline, the same
product write path with one tablet that owns every series:
  throughput  samples/s >= G3-1 min (0.95) times the baseline
  p99         p99 latency <= G3-2 max (1.10) times the baseline
  fsync       fsync per request <= the baseline plus one group commit per round (G3-3)
The throughput and p99 limits are read from the M1-G3 entry in docs/gates.json. With several
receipts (one per machine or run), the verdict uses the median ratio across receipts. The
16_separate_wals and 32_separate_wals rows, one WAL per tablet, are printed for reference only.
Exit status is 0 for a pass, 1 for a failed check and 2 for invalid arguments or coverage.
"""
import argparse
import itertools
import json
import math
import statistics
import sys
from pathlib import Path

BASELINE = '1_tablet_baseline'
CANDIDATES = ('shared_wal_16_coalesced', 'shared_wal_32_coalesced')
REFERENCES = ('16_separate_wals', '32_separate_wals')
LAYOUTS = {
    BASELINE: (1, 1),
    CANDIDATES[0]: (16, 1),
    CANDIDATES[1]: (32, 1),
    REFERENCES[0]: (16, 16),
    REFERENCES[1]: (32, 32),
}
GATES = Path(__file__).resolve().parent.parent / 'docs' / 'gates.json'


def concurrency_list(value):
    fields = value.split(',')
    if not all(s.isascii() and s.isdecimal() for s in fields):
        raise argparse.ArgumentTypeError('expected comma-separated positive integers')
    levels = [int(s) for s in fields]
    if 0 in levels or len(set(levels)) != len(levels):
        raise argparse.ArgumentTypeError('expected distinct positive concurrency levels')
    return sorted(levels)


def check_matrix(receipt, required):
    declared = receipt['parameters']['concurrency']
    if (not isinstance(declared, list) or any(type(c) is not int for c in declared)
            or sorted(declared) != required):
        raise ValueError(f'parameters.concurrency {declared!r} conflicts with required {required}')
    missing = set(itertools.product(required, LAYOUTS))
    for row in receipt['results']:
        c, scenario = row['concurrency'], row['scenario']
        if type(c) is not int or c not in required or scenario not in LAYOUTS:
            raise ValueError(f'unexpected row c={c} {scenario}')
        if (c, scenario) not in missing:
            raise ValueError(f'duplicate row c={c} {scenario}')
        missing.remove((c, scenario))
        layout = row['tablets'], row['wals']
        if any(type(n) is not int for n in layout) or layout != LAYOUTS[scenario]:
            raise ValueError(f'conflicting tablets or WAL count for c={c} {scenario}')
        median = row['median']
        for value in (median['samples_per_sec'], median['latency_us']['p99'], median['fsync_per_req']):
            if type(value) not in (int, float) or not math.isfinite(value):
                raise ValueError(f'invalid median for c={c} {scenario}')
    if missing:
        raise ValueError('missing rows: ' + ', '.join(f'c={c} {s}' for c, s in sorted(missing)))


def limits():
    gates = json.loads(GATES.read_text())['gates']
    criteria = {c['id']: c for g in gates if g['id'] == 'M1-G3' for c in g['criteria']}
    return criteria['G3-1']['min'], criteria['G3-2']['max']


def ratios(receipt, scenarios):
    """(concurrency, scenario, check) -> value for every scenario against the baseline."""
    requests = receipt['parameters']['requests_per_round']
    rows = {(r['concurrency'], r['scenario']): r['median'] for r in receipt['results']}
    found = {}
    for concurrency in sorted({c for c, _ in rows}):
        base = rows[(concurrency, BASELINE)]
        for scenario in scenarios:
            cand = rows[(concurrency, scenario)]
            found[concurrency, scenario, 'throughput'] = (cand['samples_per_sec']
                                                          / base['samples_per_sec'])
            found[concurrency, scenario, 'p99'] = (cand['latency_us']['p99']
                                                   / base['latency_us']['p99'])
            found[concurrency, scenario, 'fsync'] = (cand['fsync_per_req'] - base['fsync_per_req']
                                                     - 1 / requests)
    return found


def passed(check, value, min_throughput, max_p99):
    if check == 'throughput':
        return value >= min_throughput
    if check == 'p99':
        return value <= max_p99
    return value <= 1e-12


def table(per_receipt, verdicts, limits_, required=None):
    ok = True
    if required:
        scenarios = CANDIDATES if verdicts else REFERENCES
        keys = itertools.product(required, scenarios, ('throughput', 'p99', 'fsync'))
    else:
        keys = per_receipt[0]
    for key in keys:
        values = [r[key] for r in per_receipt]
        median = statistics.median(values)
        shown = ' '.join(f'{v:.3f}' for v in values)
        verdict = ''
        if verdicts:
            good = passed(key[2], median, *limits_)
            ok &= good
            verdict = 'PASS' if good else 'FAIL'
        print(f'{key[0]:>2} {key[1]:<24} {key[2]:<10} {shown:<24} {median:>8.3f}  {verdict}')
    return ok


def main(paths):
    if not paths:
        print(__doc__.strip(), file=sys.stderr)
        return 2
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument('--require-concurrency', type=concurrency_list, action='append', metavar='1,8')
    parser.add_argument('receipts', nargs='+')
    args = parser.parse_args(paths)
    if args.require_concurrency and len(args.require_concurrency) != 1:
        parser.error('--require-concurrency may only be specified once')
    required = args.require_concurrency[0] if args.require_concurrency else None
    candidates, references = [], []
    for path in args.receipts:
        try:
            receipt = json.loads(Path(path).read_text())
            if required:
                check_matrix(receipt, required)
            env = receipt['environment']
            print(f"{path}: {env['os']}/{env['arch']} {env['cpu_brand']} @ {env['git_head'][:12]}")
            candidates.append(ratios(receipt, CANDIDATES))
            references.append(ratios(receipt, REFERENCES))
        except (OSError, ValueError, KeyError, TypeError, ArithmeticError) as error:
            if not required:
                raise
            print(f'{path}: invalid receipt: {error}', file=sys.stderr)
            return 2
    limits_ = limits()
    print(f'baseline: {BASELINE}')
    print(f"{'c':>2} {'scenario':<24} {'check':<10} {'per receipt':<24} {'median':>8}  verdict")
    ok = table(candidates, True, limits_, required)
    print('reference only, one WAL per tablet:')
    table(references, False, limits_, required)
    print('throughput and p99 are ratios to the baseline; fsync is the excess over the allowance '
          '(<= 0 passes)')
    print('M1-G3:', 'PASS' if ok else 'FAIL')
    return 0 if ok else 1


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
