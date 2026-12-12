"""Offline checks for the failover probe's return-prefix evidence."""

import unittest

from return_prefix import audit_prefix


class ReturnPrefixTests(unittest.TestCase):
    def setUp(self):
        # An ongoing write advances the local prefix from 4 to 5 before exit.
        self.before = {7: 4, 9: 0}
        self.change = dict(kind='change', tablet=7, epoch=2, previous_prefix=5,
                           known_prefix=5, kept_prefix=5, kept_through=5, cut=8)
        self.page = dict(kind='page', tablet=7, epoch=2, reply_bytes=40,
                         min_seq=6, max_seq=8, rejoin_tail=dict(rows=2, bytes=16))
        self.metrics = dict(enrollments_kept=1, enrollments_fresh=0, replicas_reclaimed=0,
                            kept_prefix_seqs=5, rejoin_tail_seqs=3, backfill_slices=1,
                            backfill_rows=2, backfill_bytes=40, backfill_received_bytes=40,
                            backfill_rejoin_tail_rows=2, backfill_rejoin_tail_sample_bytes=16,
                            prefix_events_evicted=0)
        for name in ('covered', 'prior_prefix', 'fresh', 'other'):
            self.page[name] = dict(rows=0, bytes=0)
            self.metrics[f'backfill_{name}_rows'] = 0
            self.metrics[f'backfill_{name}_sample_bytes'] = 0

    def audit(self):
        return audit_prefix(self.before, [self.change, self.page], self.metrics)

    def test_reuses_populated_prefix_and_counts_only_sample_bytes_as_payload(self):
        self.assertEqual(self.audit(), dict(populated_before=1, reused_tablets=[7],
                                            non_sample_bytes=24, issues=[]))

    def test_repeated_copies_fail_even_when_counters_agree(self):
        for name in ('covered', 'prior_prefix'):
            with self.subTest(name=name):
                page = dict(self.page, rejoin_tail=dict(rows=1, bytes=8))
                page[name] = dict(rows=1, bytes=8)
                metrics = dict(self.metrics, backfill_rejoin_tail_rows=1,
                               backfill_rejoin_tail_sample_bytes=8)
                metrics[f'backfill_{name}_rows'] = 1
                metrics[f'backfill_{name}_sample_bytes'] = 8
                issues = audit_prefix(self.before, [self.change, page], metrics)['issues']
                self.assertCountEqual(issues, ['7/2 unexpected sample class for enrollment',
                                               f'nonzero {name} rows'])

    def test_tail_label_cannot_hide_copy_of_kept_prefix(self):
        self.page['min_seq'] = 5
        self.assertEqual(self.audit()['issues'], ['7/2 copied an earlier prefix'])

    def test_reclaim_does_not_erase_history_on_later_fresh_enrollment(self):
        reclaim = dict(self.change, epoch=3, previous_prefix=8, known_prefix=8,
                       cut=None, kept_through=None, kept_prefix=0)
        fresh = dict(reclaim, epoch=4, previous_prefix=0, cut=10)
        page = dict(self.page, epoch=4, fresh=self.page['rejoin_tail'],
                    rejoin_tail=dict(rows=0, bytes=0))
        self.metrics.update(replicas_reclaimed=1, enrollments_fresh=1,
                            backfill_fresh_rows=2, backfill_fresh_sample_bytes=16,
                            backfill_slices=2, backfill_rows=4, backfill_bytes=80,
                            backfill_received_bytes=80)
        events = [self.change, self.page, reclaim, fresh, page]
        audit = audit_prefix(self.before, events, self.metrics)
        self.assertEqual(audit['issues'], ['7/4 previous prefix not retained',
                                           '7/4 copied an earlier prefix'])

    def test_wrong_totals_including_expected_zero(self):
        for key in ('kept_prefix_seqs', 'rejoin_tail_seqs', 'backfill_rows', 'backfill_bytes',
                    'backfill_rejoin_tail_sample_bytes', 'backfill_covered_rows'):
            with self.subTest(key=key):
                metrics = dict(self.metrics)
                metrics[key] += 1
                audit = audit_prefix(self.before, [self.change, self.page], metrics)
                self.assertEqual(audit['issues'], [f'{key} differs from events'])

    def test_missing_zero_counter_is_not_evidence_of_zero(self):
        del self.metrics['backfill_prior_prefix_rows']
        with self.assertRaisesRegex(KeyError, 'backfill_prior_prefix_rows'):
            self.audit()

    def test_received_bytes_must_match_installed_pages(self):
        self.metrics['backfill_received_bytes'] += 1
        self.assertEqual(self.audit()['issues'], ['uninstalled reply bytes'])

    def test_truncated_history_fails_even_when_visible_totals_match(self):
        self.metrics['prefix_events_evicted'] = 1
        self.assertEqual(self.audit()['issues'], ['truncated event history'])

    def test_origins_must_be_ordered_and_within_cut(self):
        for first, last in ((0, 8), (8, 6), (6, 9)):
            with self.subTest(first=first, last=last):
                self.page.update(min_seq=first, max_seq=last)
                self.assertEqual(self.audit()['issues'], ['7/2 origins outside enrollment'])

    def test_nonempty_page_requires_integer_origins(self):
        for first, last in ((None, 8), (6, None), (6.5, 8), (6, '8')):
            with self.subTest(first=first, last=last):
                self.page.update(min_seq=first, max_seq=last)
                self.assertEqual(self.audit()['issues'], ['7/2 invalid sequence range'])

    def test_empty_page_has_only_reply_overhead_and_no_origins(self):
        self.page.update(min_seq=None, max_seq=None, rejoin_tail=dict(rows=0, bytes=0))
        self.metrics.update(backfill_rows=0, backfill_rejoin_tail_rows=0,
                            backfill_rejoin_tail_sample_bytes=0)
        audit = self.audit()
        self.assertEqual(audit['issues'], [])
        self.assertEqual(audit['non_sample_bytes'], 40)
        self.page['max_seq'] = 8
        self.assertEqual(self.audit()['issues'], ['7/2 empty page reported origins'])

    def test_page_must_match_tablet_and_epoch(self):
        for tablet, epoch in ((9, 2), (7, 1)):
            with self.subTest(tablet=tablet, epoch=epoch):
                self.page.update(tablet=tablet, epoch=epoch)
                self.assertEqual(self.audit()['issues'], [f'{tablet}/{epoch} no matching enrollment'])

    def test_unrelated_enrollment_does_not_prove_reuse(self):
        self.before = {9: 4}
        self.assertEqual(self.audit()['issues'], ['no populated pre-signal tablet exercised re-enrollment'])
