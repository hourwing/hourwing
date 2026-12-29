"""Regression tests for explicit G3 coverage using recorded product receipts."""

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]
EVIDENCE = ROOT / 'docs/evidence/2026-12-15-engine-performance-and-catalog.json'
REQUIRE = ('--require-concurrency', '1,8')


class G3GateTests(unittest.TestCase):
    def setUp(self):
        self.runs = json.loads(EVIDENCE.read_bytes())['m1_g3_real_disk_5runs']

    def judge(self, runs, options=REQUIRE):
        with tempfile.TemporaryDirectory() as tmp:
            paths = []
            for n, run in enumerate(runs, 1):
                path = Path(tmp) / f'r{n}.json'
                path.write_text(json.dumps(run))
                paths.append(path)
            return subprocess.run(
                [sys.executable, '-B', ROOT / 'tools/g3_gate.py', *options, *paths],
                capture_output=True, text=True,
            )

    def assert_rejected(self, result, message):
        self.assertEqual(result.returncode, 2, result.stdout)
        self.assertIn(message, result.stderr)
        self.assertNotIn('Traceback', result.stderr)
        self.assertNotIn('PASS', result.stdout)

    def test_ledger_command_preserves_recorded_failure(self):
        gates = json.loads((ROOT / 'docs/gates.json').read_bytes())['gates']
        method = next(g['method'] for g in gates if g['id'] == 'M1-G3')
        self.assertEqual(method['concurrency'], [1, 8])
        self.assertIn(' '.join(REQUIRE), method['judge'])
        result = self.judge(self.runs)
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(result.stdout.count('  PASS'), 11)
        self.assertIn('0.948  FAIL', result.stdout)
        self.assertIn('M1-G3: FAIL', result.stdout)

    def test_missing_level_in_first_or_later_receipt(self):
        for index in (0, 1):
            with self.subTest(index=index):
                runs = self.runs[:2]
                runs[index] = {**runs[index], 'results': [
                    r for r in runs[index]['results'] if r['concurrency'] != 8
                ]}
                result = self.judge(runs)
                self.assert_rejected(result, 'missing rows: c=8')
                self.assertIn(f'r{index + 1}.json', result.stderr)

    def test_custom_level_with_and_without_explicit_coverage(self):
        for run in self.runs:
            run['parameters']['concurrency'] = [8]
            run['results'] = [r for r in run['results'] if r['concurrency'] == 8]
        self.assert_rejected(self.judge(self.runs), 'parameters.concurrency')
        for options in ((), ('--require-concurrency', '8')):
            with self.subTest(options=options):
                result = self.judge(self.runs, options)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(result.stdout.count('  PASS'), 6)
                self.assertIn('M1-G3: PASS', result.stdout)

    def test_duplicate_and_missing_baseline_candidate_or_reference(self):
        run = self.runs[0]
        rows = run['results']
        for row in rows:
            if row['concurrency'] != 1:
                continue
            with self.subTest(scenario=row['scenario']):
                duplicate = {**run, 'results': rows + [row]}
                missing = {**run, 'results': [r for r in rows if r is not row]}
                self.assert_rejected(self.judge([duplicate]), 'duplicate row')
                self.assert_rejected(self.judge([missing]), 'missing rows')

    def test_conflicting_layout_or_declaration(self):
        run = self.runs[0]
        run['parameters']['concurrency'] = [1, 8, 8]
        self.assert_rejected(self.judge([run]), 'parameters.concurrency')
        run['parameters']['concurrency'] = [1, 8]
        run['results'][0]['wals'] = 32
        self.assert_rejected(self.judge([run]), 'conflicting')

    def test_incomplete_reference_is_rejected_before_verdicts(self):
        reference = self.runs[-1]['results'][-1]
        del reference['median']['latency_us']['p99']
        self.assert_rejected(self.judge(self.runs), 'p99')

    def test_invalid_or_repeated_option(self):
        for value in ('', '1,', '0', '-1', '8,8', '1.5', '1,x'):
            with self.subTest(value=value):
                result = self.judge(self.runs[:1], ('--require-concurrency', value))
                self.assert_rejected(result, '--require-concurrency')
        self.assert_rejected(self.judge(self.runs[:1], REQUIRE + REQUIRE), 'only be specified once')


if __name__ == '__main__':
    unittest.main()
