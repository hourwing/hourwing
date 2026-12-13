"""Offline only. No sockets, cluster, process, wall-clock waits or test binary."""

import http.client
import importlib.util
import json
import unittest
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import MagicMock, Mock, patch


spec = importlib.util.spec_from_file_location('failover_probe', Path(__file__).with_name('failover-probe.py'))
probe = importlib.util.module_from_spec(spec)
spec.loader.exec_module(probe)
BASE = 1700000000000


def raw(keys):
    rows = {}
    for w, seq in sorted(keys):
        row = rows.setdefault((w, seq % 32), {
            'metric': {'__name__': 'failover_probe', 's': str(seq % 32), 'w': str(w)},
            'timestamps': [], 'values': [],
        })
        row['timestamps'].append(BASE + 1000 * seq)
        row['values'].append(float(seq))
    return b''.join(json.dumps(row).encode() + b'\n' for row in rows.values())


def topology():
    routes = []
    storage = {k: {'tablets': []} for k in (1, 2, 3)}
    for t in range(1, 33):
        route = dict(tablet_id=t, epoch=7, primary_node=(t - 1) % 3 + 1, secondary_node=t % 3 + 1,
                     primary_caught_up=True, secondary_caught_up=True, primary_lease_valid=True)
        routes.append(route)
        for role in ('Primary', 'Secondary'):
            storage[route[role.lower() + '_node']]['tablets'].append(
                dict(tablet=t, role=role, epoch=7, durable=20, committed=20))
    return routes, storage


def recorded(outcomes):
    """Exercise the actual writer one at a time with deterministic stop and HTTP replies."""
    log = probe.WriteLog()
    with patch.object(probe.time, 'sleep'):
        for k in range(6):
            replies = outcomes.get(k, [204])
            stop = Mock()
            stop.is_set.side_effect = [False] * len(replies) + [True]
            post = Mock(side_effect=[(v, b'refused') if isinstance(v, int) else v for v in replies])
            log.writer(k, post, stop, 0)
    return log


class OrderedRawHistory(unittest.TestCase):
    expected = {(0, 0), (0, 32)}
    optional = {(0, 64), (1, 0)}

    def verify(self, body):
        return probe.verify_acknowledgements(body, BASE, self.expected, self.optional)

    def test_optional_exact_keys_and_per_series_order(self):
        self.assertEqual(self.verify(raw({(1, 0)}) + raw(self.expected)), {(1, 0)})
        self.assertFalse(self.verify(raw(self.expected)))

    def test_missing_extra_duplicate_or_split_history(self):
        for body in (b'', raw({(0, 0)}), raw(self.expected | {(1, 1)}),
                     raw(self.expected) * 2, raw({(0, 0)}) + raw({(0, 32)})):
            with self.subTest(body=body), self.assertRaises(RuntimeError):
                self.verify(body)
        with self.assertRaises(RuntimeError):
            probe.verify_acknowledgements(raw(self.optional), BASE, set(), self.optional)

    def test_reordered_pairs_bad_types_and_wrong_series(self):
        original = raw(self.expected)
        for change in (
            {'timestamps': [BASE + 32000, BASE], 'values': [32, 0]},
            {'timestamps': [BASE, BASE], 'values': [0, 0]},
            {'timestamps': [], 'values': []}, {'values': [0]},
            {'timestamps': [float(BASE), BASE + 32000]},
            {'timestamps': [BASE + 1, BASE + 32000]},
            {'values': [False, 32]}, {'values': [0, 31]},
        ):
            with self.subTest(change=change), self.assertRaises(RuntimeError):
                self.verify(json.dumps(dict(json.loads(original), **change)))
        for change in ({'w': '00'}, {'w': 0}, {'s': '01'}, {'s': '1'}, {'__name__': 'other'}, {'x': 'tag'}):
            row = json.loads(original)
            row['metric'].update(change)
            with self.subTest(change=change), self.assertRaises(RuntimeError):
                self.verify(json.dumps(row))
        with self.assertRaisesRegex(RuntimeError, 'duplicate JSON'):
            self.verify(original.replace(b'"w":', b'"w": "bad", "w":'))


class ReplicaStatus(unittest.TestCase):
    def test_local_alignment_requires_two_distinct_nodes_per_tablet(self):
        routes, storage = topology()
        cut = probe.replica_cut(routes, storage)
        self.assertEqual(len(cut), 32)
        self.assertEqual(cut[1], (1, 2, 7, 20))
        routes[0]['secondary_node'] = 1
        storage[1]['tablets'].append(storage[2]['tablets'].pop(0))
        with self.assertRaises(RuntimeError):
            probe.replica_cut(routes, storage)

    def test_missing_duplicate_route_role_epoch_durability_coverage_and_lease(self):
        for fault in ('missing', 'duplicate', 'route', 'moved', 'epoch', 'durable',
                      'primary_caught_up', 'secondary_caught_up', 'primary_lease_valid'):
            routes, storage = topology()
            local = storage[1]['tablets']
            if fault == 'missing':
                local.pop()
            elif fault == 'duplicate':
                local.append(local[0])
            elif fault == 'route':
                routes.append(routes[0])
            elif fault == 'moved':
                routes[0]['primary_node'] = 3
            elif fault == 'epoch':
                local[0]['epoch'] += 1
            elif fault == 'durable':
                local[0]['durable'] -= 1
            else:
                routes[0][fault] = False
            with self.subTest(fault=fault), self.assertRaises((RuntimeError, KeyError)) as failure:
                probe.replica_cut(routes, storage)
            self.assertNotIsInstance(failure.exception, probe.PendingPrefix)

    def test_pending_and_lag_are_not_cuts(self):
        for committed in (20, 21):
            routes, storage = topology()
            storage[2]['tablets'][0].update(durable=21, committed=committed)
            with self.assertRaises(probe.PendingPrefix):
                probe.replica_cut(routes, storage)

    def test_poisoned_or_wrong_process_status_is_rejected(self):
        cluster = MagicMock()
        (cluster.work / 'layout.json').read_text.return_value = '{"peer":{"2":100}}'
        cluster.procs[2].pid = 123
        for fault in ({'poisoned': True}, {'node': 3}, {'pid': 124}):
            storage = dict(node=2, pid=123, poisoned=False)
            storage.update(fault)
            with patch.object(probe.online, 'peer_status', return_value={'storage': storage}):
                with self.subTest(fault=fault), self.assertRaisesRegex(RuntimeError, 'invalid storage'):
                    probe.local_storage(cluster, 2)


class RetryAudit(unittest.TestCase):
    def setUp(self):
        # Writer 0 has one ACK, then 13 refusals. The other five writers each have one ACK.
        self.log = recorded({0: [204] + [503] * 13})
        self.acks = {(k, 0) for k in range(6)}
        self.failed = {(0, i) for i in range(1, 14)}
        self.visible = self.failed - {(0, 1), (0, 9)}
        self.points = self.acks | self.visible
        self.cut = probe.replica_cut(*topology())
        self.ledger = {}
        self.sent = []
        self.reads = []

    def advance(self):
        p, s, epoch, seq = self.cut[1]
        self.cut[1] = p, s, epoch, seq + 1

    def export(self, node):
        self.reads.append(node)
        return raw(self.points)

    def retry(self, node, k, seq):
        self.sent.append((node, (k, seq)))
        if (k, seq) not in self.points:
            self.points.add((k, seq))
            self.advance()
        return 204, b''

    def audit(self, *, read_cut=None, export=None, retry=True):
        probe.audit_writes(self.ledger, self.log, BASE, 2, 1, read_cut or self.cut.copy,
                           export or self.export, self.retry if retry is True else retry)

    def test_pending_then_advancing_prefix_rechecks_export_before_first_retry(self):
        initial = self.cut.copy()
        self.advance()
        stable = self.cut.copy()
        sequence = iter([probe.PendingPrefix('pending', initial), initial, stable])
        events = []

        def read():
            cut = next(sequence, None)
            if isinstance(cut, Exception):
                events.append('pending')
                raise cut
            events.append('aligned')
            return cut or self.cut.copy()

        def export(node):
            events.append('export')
            if not self.reads:
                self.reads.append(node)
                return raw(self.points - {(0, 13)})
            return self.export(node)

        with patch.object(probe.time, 'sleep') as sleep:
            self.audit(read_cut=read, export=export)
        self.assertEqual(sleep.call_count, 2)
        self.assertEqual(events[:7], ['pending', 'aligned', 'export', 'aligned', 'aligned', 'export', 'aligned'])
        self.assertEqual(self.reads, [2, 2, 1, 2])
        self.assertEqual(self.sent, [(1, key) for key in sorted(self.visible)]
                         + [(1, (0, 1)), (1, (0, 9))] + [(2, key) for key in sorted(self.failed)])
        self.assertEqual(self.ledger['verified'], 6)
        self.assertEqual(self.ledger['unacknowledged_visible'], 11)
        self.assertEqual(self.ledger['pairs'], 32)
        replay = self.ledger['replay']
        self.assertEqual((replay['verified'], replay['unacknowledged_visible'], replay['pairs']), (19, 0, 32))
        self.assertEqual((replay['original_failures'], replay['passes']), (13, 2))
        self.assertEqual((replay['visible_before_retry'], replay['absent_before_retry']), (11, 2))
        self.assertEqual(self.log.acknowledged, self.acks)
        self.assertEqual(self.log.uncertain, self.failed)
        self.assertEqual(len(self.log.records), 19)
        self.assertEqual(self.log.errors['refused'][2], 13)

    def test_lww_hides_duplicate_commit_but_the_first_or_second_retry_must_fail(self):
        for ingress, reason in ((1, 'first retry'), (2, 'repeated retry')):
            def double_commit(node, k, seq):
                if node == ingress and seq == 13:
                    self.advance()  # Exported timestamp and value stay identical.
                return self.retry(node, k, seq)

            with self.subTest(ingress=ingress), self.assertRaisesRegex(RuntimeError, reason):
                self.audit(retry=double_commit)
            self.assertEqual(self.ledger['unacknowledged_visible'], 11)
            self.assertNotIn('replay', self.ledger)
            if ingress == 1:
                self.assertTrue(all(key in self.visible for _, key in self.sent))

    def test_never_replay_before_verified_baseline_or_after_a_failed_retry(self):
        with self.assertRaises(RuntimeError):
            self.audit(export=lambda node: raw(self.points - {(1, 0)}))
        self.assertFalse(self.sent)
        with patch.object(probe.time, 'sleep'), self.assertRaises(probe.PendingPrefix):
            self.audit(read_cut=Mock(side_effect=probe.PendingPrefix('still pending', self.cut)))
        self.assertFalse(self.sent)
        refused = Mock(return_value=(503, b''))
        with self.assertRaisesRegex(RuntimeError, 'HTTP 503'):
            self.audit(retry=refused)
        self.assertEqual(refused.call_count, 1)
        self.assertEqual(self.ledger['unacknowledged_visible'], 11)

    def test_retry_204_still_requires_every_point(self):
        with self.assertRaisesRegex(RuntimeError, '2 missing'):
            self.audit(retry=lambda *args: (204, b''))
        self.assertEqual(self.reads, [2, 1])

    def test_unsettled_after_retry_is_fatal_without_polling(self):
        read = Mock(side_effect=[self.cut, self.cut, probe.PendingPrefix('post-retry', self.cut)])
        with patch.object(probe.time, 'sleep') as sleep, self.assertRaises(probe.PendingPrefix):
            self.audit(read_cut=read)
        sleep.assert_not_called()
        self.assertEqual(len(self.sent), 11)

    def test_waiting_cannot_hide_a_committed_regression_or_a_role_swap(self):
        for changed in ((1, 2, 7, 19), (2, 1, 7, 20), (1, 2, 8, 20)):
            later = self.cut.copy()
            later[1] = changed
            read = Mock(side_effect=[probe.PendingPrefix('pending', self.cut), later])
            with patch.object(probe.time, 'sleep'), self.assertRaisesRegex(RuntimeError, 'regressed'):
                self.audit(read_cut=read)
        self.assertFalse(self.sent)
        self.assertFalse(self.reads)

    def test_no_automatic_resend(self):
        self.audit(retry=None)
        self.assertEqual(self.ledger, {'verified': 6, 'unacknowledged_visible': 11, 'pairs': 32})
        self.assertFalse(self.sent)
        self.assertEqual(self.reads, [2])


class WritersAndTimeline(unittest.TestCase):
    def test_ambiguous_transport_outcomes_are_never_acks(self):
        log = recorded({0: [204, OSError(), http.client.IncompleteRead(b'body'), 503, 204]})
        log.check()
        self.assertEqual([r[2] for r in log.records[:5]], [204, -1, -1, 503, 204])
        self.assertEqual(log.uncertain, {(0, 1), (0, 2), (0, 3)})
        self.assertEqual(sum(row[2] for row in log.errors.values()), 3)

    def test_writer_failure_empty_writer_or_lost_classification_must_fail(self):
        for failure in (RuntimeError('bad writer'), SystemExit(2), http.client.BadStatusLine('bad status')):
            log = recorded({3: [204, failure]})
            with self.assertRaisesRegex(RuntimeError, 'writer 3 incomplete: pending=1'):
                log.check()
        with self.assertRaisesRegex(RuntimeError, 'writer 0 incomplete'):
            recorded({0: []}).check()
        for fault in ('missing', 'ambiguous', 'count'):
            log = recorded({})
            if fault == 'missing':
                log.acknowledged.remove((4, 0))
            elif fault == 'ambiguous':
                log.uncertain.add((4, 0))
            else:
                log.records.pop()
            with self.subTest(fault=fault), self.assertRaises(RuntimeError):
                log.check()

    def test_no_starts_is_neither_failure_nor_success_even_during_long_requests(self):
        records = [(0.0, 0.1, 204), (0.1, 3.0, 503), (3.0, 0.1, 503), (3.5, 0.1, 204)]
        timeline, stats = probe.time_buckets(records, 3.8, -4.5)
        self.assertEqual(timeline, [[4.5, 1, 2], [5.0, 0, 0], [5.5, 0, 0], [6.0, 0, 0],
                                    [6.5, 0, 0], [7.0, 0, 0], [7.5, 0, 1], [8.0, 1, 1]])
        self.assertEqual(stats['empty_buckets_s'], 2.5)
        self.assertEqual(stats['all_failing_buckets_s'], 0.5)
        self.assertEqual(stats['partly_failing_buckets_s'], 0.5)
        self.assertEqual(stats['all_failing_window'], [7.5, 8.0])
        self.assertEqual(probe.time_buckets([(0.0, 10, 204)], 1.49, 0)[0],
                         [[0.0, 1, 1], [0.5, 0, 0]])


class ExitConditions(unittest.TestCase):
    def setUp(self):
        self.args = probe.parse_args(['binary', 'work', 'leader', '20', '--planned-gate'])
        self.summary = {
            'writes': {'204': 6, '503': 1}, 'refusal_span_s': 0.49999,
            'victim_exit_status': 0, 't_victim_ready': 35.0, 'leader_after': 2,
            'ledger': dict(verified=6, pairs=32, primaries=[11, 11, 10], secondaries=[10, 11, 11]),
        }
        self.status = {'raft': {'expansion': None}, 'tablets': topology()[0]}

    def check(self, starts=12):
        probe.check_result(self.args, self.summary, [(starts, 0.2, 204)], 11, 31, self.status)

    def test_planned_gate_strict_threshold_and_placement(self):
        self.assertEqual(self.args.mode, 'stop')
        self.check()
        with self.assertRaisesRegex(SystemExit, 'no confirmed'):
            self.check(30.9)
        for change in ({'victim_exit_status': 1}, {'t_victim_ready': None}, {'leader_after': None},
                       {'refusal_span_s': 0.5}, {'writes': {'204': 6, '-1': 1}}):
            with patch.dict(self.summary, change), self.subTest(change=change), self.assertRaises(SystemExit):
                self.check()
        self.summary['ledger']['secondaries'] = [12, 10, 10]
        with self.assertRaisesRegex(SystemExit, 'placement'):
            self.check()

    def test_crash_verification_and_prefix_failures_return_nonzero(self):
        self.args = probe.parse_args(['binary', 'work', 'leader', '12', 'kill',
                                      '--return-prefix', '--retry-uncertain'])
        self.assertTrue(self.args.retry_uncertain)
        self.summary['return_prefix'] = {'issues': ['missing prefix']}
        with self.assertRaisesRegex(SystemExit, 'prefix'):
            self.check()
        self.summary['return_prefix']['issues'] = []
        self.summary['ledger']['verification_failed'] = 'retry failed'
        with self.assertRaisesRegex(SystemExit, 'retry failed'):
            self.check()
        del self.summary['ledger']['verification_failed']
        self.summary['ledger']['verified'] -= 1
        with self.assertRaisesRegex(SystemExit, 'acknowledgement'):
            self.check()


class OfflineReports(unittest.TestCase):
    def test_json_preserves_original_refusals_even_when_replay_fails(self):
        # Every process, transport, clock, worker and output file is a test double.
        for status in (204, 503):
            with self.subTest(retry=status), ExitStack() as stack:
                routes, storage = topology()
                args = probe.parse_args(['binary', 'work', 'leader', '12', 'kill',
                                         '--retry-uncertain', '--return-prefix'])
                outputs = {name: Mock() for name in ('timeline.json', 'return-prefix.json', 'status-after.json')}
                args.work = MagicMock()
                args.work.exists.return_value = False
                args.work.__truediv__.side_effect = outputs.__getitem__
                ql = Mock(NODES=[1, 2, 3])
                cluster = ql.Cluster.return_value
                cluster.http = {i: i for i in storage}
                cluster.procs = {i: Mock() for i in storage}
                ql.reap.return_value = (-9, None)
                ql.metrics.return_value = {}
                storage[1]['repair'] = {'prefix_events': []}
                data = {'tablets': routes, 'nodes': [{'primary_tablets': n} for n in (11, 11, 10)]}
                with patch.object(probe.time, 'monotonic', return_value=0.1):
                    log = recorded({0: [204, 503]})
                exported = raw(log.acknowledged | log.uncertain)

                def get(node, path, timeout):
                    if path == '/-/ready':
                        return 200, b''
                    if path == '/api/v1/status/cluster':
                        return 200, json.dumps({'data': data}).encode()
                    self.assertEqual(path, probe.online.mixed.API + '/export?match[]=failover_probe')
                    return 200, exported

                def restart(c, node, label):
                    c.procs[node] = Mock()

                ql.get.side_effect = get
                ql.post.return_value = (status, b'')
                stack.enter_context(patch.multiple(
                    probe, ql=ql, parse_args=Mock(return_value=args), WriteLog=Mock(return_value=log),
                    raft=Mock(return_value={'leader': 1, 'term': 2}), launch_one=restart,
                    local_storage=lambda c, node: storage[node], prefix_baseline=Mock(return_value={1: 1}),
                    threading=Mock(), time=Mock()))
                stack.enter_context(patch.object(probe.online, 'status', return_value=data))
                stack.enter_context(patch.object(probe.return_prefix, 'audit_prefix', return_value={'issues': []}))
                stack.enter_context(patch('builtins.print'))
                probe.time.time.return_value = BASE // 1000 + 7200
                probe.time.monotonic.side_effect = [0, 10, 11, 23, 23, 24, 24, 68]
                if status == 204:
                    probe.main()
                else:
                    with self.assertRaisesRegex(SystemExit, 'HTTP 503'):
                        probe.main()
                cluster.stop.assert_called_once_with()
                summary = json.loads(outputs['timeline.json'].write_text.call_args.args[0])['summary']
                prefix = json.loads(outputs['return-prefix.json'].write_text.call_args.args[0])
                self.assertEqual(summary['writes'], {'204': 6, '503': 1})
                self.assertEqual(summary['errors']['refused'][2], 1)
                self.assertEqual(prefix['http_204'], 6)
                ledger = summary['ledger']
                self.assertEqual(prefix['ledger'], ledger)
                self.assertEqual((ledger['verified'], ledger['unacknowledged_visible']), (6, 1))
                self.assertEqual('verification_failed' in ledger, status == 503)
                self.assertEqual(bool(prefix['audit']['issues']), status == 503)
                self.assertEqual(ql.post.call_count, 2 if status == 204 else 1)
                for request in ql.post.call_args_list:
                    self.assertEqual(request.args[2], probe.sample_payload(BASE, 0, 1))


if __name__ == '__main__':
    unittest.main()
