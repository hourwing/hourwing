#!/usr/bin/env python3
"""Judge M1-G3 shared WAL benchmark receipts against the confirmed gate thresholds.

Usage: python3 -B tools/g3_gate.py RECEIPT.json [RECEIPT.json ...]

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
Exit status is 0 when every check passes and 1 otherwise.
"""
import json
import statistics
import sys
from pathlib import Path

BASELINE = '1_tablet_baseline'
CANDIDATES = ('shared_wal_16_coalesced', 'shared_wal_32_coalesced')
REFERENCES = ('16_separate_wals', '32_separate_wals')
GATES = Path(__file__).resolve().parent.parent / 'docs' / 'gates.json'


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


def table(per_receipt, verdicts, limits_):
    ok = True
    for key in per_receipt[0]:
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
    receipts = []
    for path in paths:
        receipt = json.loads(Path(path).read_text())
        env = receipt['environment']
        print(f"{path}: {env['os']}/{env['arch']} {env['cpu_brand']} @ {env['git_head'][:12]}")
        receipts.append(receipt)
    limits_ = limits()
    print(f'baseline: {BASELINE}')
    print(f"{'c':>2} {'scenario':<24} {'check':<10} {'per receipt':<24} {'median':>8}  verdict")
    ok = table([ratios(r, CANDIDATES) for r in receipts], True, limits_)
    print('reference only, one WAL per tablet:')
    table([ratios(r, REFERENCES) for r in receipts], False, limits_)
    print('throughput and p99 are ratios to the baseline; fsync is the excess over the allowance '
          '(<= 0 passes)')
    print('M1-G3:', 'PASS' if ok else 'FAIL')
    return 0 if ok else 1


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
