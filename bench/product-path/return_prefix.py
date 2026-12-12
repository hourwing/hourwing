"""Offline audit of repair events and counters collected by the failover probe."""

from collections import Counter


def audit_prefix(before, events, metrics):
    """Check every change and page, including later moves of the same tablet."""
    classes = ('covered', 'prior_prefix', 'rejoin_tail', 'fresh', 'other')
    totals = Counter()
    known, latest, reused = {}, {}, set()
    issues = []
    for event in events:
        tablet, epoch = event['tablet'], event['epoch']
        if event['kind'] == 'change':
            cut, keep = event['cut'], event['kept_through']
            prefix = event['kept_prefix']
            known[tablet] = max(known.get(tablet, 0), event['previous_prefix'], prefix)
            if known[tablet] != event['known_prefix']:
                raise RuntimeError(f'inconsistent prefix history on tablet {tablet}')
            latest[tablet] = event
            if cut is None:
                totals['replicas_reclaimed'] += 1
                continue
            if keep is None:
                totals['enrollments_fresh'] += 1
                if prefix:
                    issues.append(f'{tablet}/{epoch} fresh enrollment reported a kept prefix')
            else:
                totals['enrollments_kept'] += 1
                totals['kept_prefix_seqs'] += prefix
                totals['rejoin_tail_seqs'] += cut - keep
                if not 0 <= prefix == keep <= cut:
                    issues.append(f'{tablet}/{epoch} incomplete or invalid prefix')
            if prefix < max(before.get(tablet, 0), known[tablet]):
                issues.append(f'{tablet}/{epoch} previous prefix not retained')
            elif before.get(tablet, 0) and keep is not None:
                reused.add(tablet)
            continue

        if event['kind'] != 'page':
            raise RuntimeError('unknown repair event')
        totals['backfill_slices'] += 1
        totals['backfill_bytes'] += event['reply_bytes']
        rows = sample_bytes = 0
        for name in classes:
            bucket = event[name]
            if bucket['rows'] < 0 or bucket['bytes'] < bucket['rows'] or (
                    not bucket['rows'] and bucket['bytes']):
                raise RuntimeError(f'invalid {name} counts on {tablet}/{epoch}')
            rows += bucket['rows']
            sample_bytes += bucket['bytes']
            totals[f'backfill_{name}_rows'] += bucket['rows']
            totals[f'backfill_{name}_sample_bytes'] += bucket['bytes']
        totals['backfill_rows'] += rows
        if sample_bytes > event['reply_bytes']:
            raise RuntimeError(f'invalid sample size on {tablet}/{epoch}')
        first, last = event['min_seq'], event['max_seq']
        if not rows:
            if first is not None or last is not None:
                issues.append(f'{tablet}/{epoch} empty page reported origins')
            continue
        change = latest.get(tablet)
        if not change or change['epoch'] != epoch or change['cut'] is None:
            issues.append(f'{tablet}/{epoch} no matching enrollment')
        elif type(first) is not int or type(last) is not int:
            issues.append(f'{tablet}/{epoch} invalid sequence range')
        elif not 1 <= first <= last <= change['cut']:
            issues.append(f'{tablet}/{epoch} origins outside enrollment')
        elif first <= max(before.get(tablet, 0), known[tablet]):
            issues.append(f'{tablet}/{epoch} copied an earlier prefix')
        else:
            expected_class = 'fresh' if change['kept_through'] is None else 'rejoin_tail'
            if event[expected_class]['rows'] != rows:
                issues.append(f'{tablet}/{epoch} unexpected sample class for enrollment')

    # Check zero counters too. A missing series must not look like a measured zero.
    expected = ['enrollments_kept', 'enrollments_fresh', 'replicas_reclaimed', 'kept_prefix_seqs',
                'rejoin_tail_seqs', 'backfill_bytes', 'backfill_rows', 'backfill_slices']
    expected += [f'backfill_{name}_{unit}' for name in classes for unit in ('rows', 'sample_bytes')]
    for key in expected:
        if metrics[key] != totals[key]:
            issues.append(f'{key} differs from events')
    if metrics['prefix_events_evicted']:
        issues.append('truncated event history')
    if metrics['backfill_received_bytes'] != totals['backfill_bytes']:
        issues.append('uninstalled reply bytes')
    if not reused:
        issues.append('no populated pre-signal tablet exercised re-enrollment')
    for name in ('covered', 'prior_prefix', 'other'):
        if totals[f'backfill_{name}_rows']:
            issues.append(f'nonzero {name} rows')
    return dict(populated_before=sum(bool(n) for n in before.values()), reused_tablets=sorted(reused),
                non_sample_bytes=totals['backfill_bytes'] - sum(
                    totals[f'backfill_{name}_sample_bytes'] for name in classes), issues=issues)
