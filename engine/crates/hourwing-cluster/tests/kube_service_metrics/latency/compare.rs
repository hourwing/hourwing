// SPDX-License-Identifier: Apache-2.0

use super::batch::{authorized, links, pair};
use super::*;

#[test]
fn rollout_preserves_each_batch_and_only_the_committed_peer_scrapes() {
    let source = rolling();
    let grant = authorized();
    let (_root, mut pool, a, c) = pair();
    let links = links(&a, &c);
    let before = &links[..1];
    let after = &links[1..];
    // Only C is requested after the split, but history must authorize A+C.
    let budget = Budget {
        max_endpoints: 2,
        max_queries: 3,
        max_points: 15,
        ..MAX
    };
    let short = Budget {
        max_queries: 2,
        ..budget
    };
    assert_eq!(
        source.compare_latency(before, after, &grant, &pool, [11, 13, 16], short),
        Err(Error::Budget)
    );
    let read = |pool: &Pool| {
        let out = source
            .compare_latency(before, after, &grant, pool, [11, 13, 16], budget)
            .unwrap();
        assert_eq!(
            out.before,
            source
                .read_latency_batch(before, &grant, pool, 11, 13, MAX)
                .unwrap()
        );
        assert_eq!(
            out.after,
            source
                .read_latency_batch(after, &grant, pool, 13, 16, MAX)
                .unwrap()
        );
        out
    };
    let initial = read(&pool);
    assert_eq!(initial.before[0].pod_uid, "pod-a");
    assert_eq!(initial.after[0].pod_uid, "pod-c");
    assert!(matches!(
        initial.before[0].observation,
        Observation::Interval { count: 10, .. }
    ));
    assert_gap(&initial.after[0], Gap::MissingScrape);
    assert_eq!(initial.after[0].buckets[0].samples.len(), 2);
    let expanded = source
        .compare_latency(before, &links, &grant, &pool, [11, 13, 16], MAX)
        .unwrap();
    assert_eq!(expanded.before, initial.before);
    assert_eq!(
        expanded.after,
        source
            .read_latency_batch(&links, &grant, &pool, 13, 16, MAX)
            .unwrap()
    );
    write(&mut pool, vec![], &rows(&c, &[(14, [50.; 3])]), false);
    assert_eq!(read(&pool), initial);
    pool.advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq(2))
        .unwrap();
    let complete = read(&pool);
    let cut = Some(ReadWatermark::new(Epoch::FIRST, TabletSeq(2)));
    assert_eq!(complete.before[0].watermark, cut);
    assert_eq!(complete.after[0].watermark, cut);
    assert_eq!(complete.before[0].buckets, initial.before[0].buckets);
    assert!(matches!(
        complete.after[0].observation,
        Observation::Interval { count: 200, .. }
    ));
}

#[test]
fn a_split_inside_one_membership_charges_twice_but_never_bridges_a_reset() {
    let source = history();
    let grant = auth();
    let (_root, mut pool, a, c) = pair();
    let links = links(&a, &c);
    let same = &links[..1];
    write(&mut pool, vec![], &rows(&a, &[(12, [300.; 3])]), true);
    let whole = source
        .read_latency(&same[0], &grant, &pool, 11, 16, MAX)
        .unwrap();
    assert_gap(&whole, Gap::Reset);
    let budget = Budget {
        max_queries: 2,
        max_points: 15,
        ..EXACT
    };
    let read = |b| source.compare_latency(same, same, &grant, &pool, [11, 13, 16], b);
    let out = read(budget).unwrap();
    for (side, lo, hi, expected) in [
        (&out.before, 11, 13, (300, 0.495)),
        (&out.after, 13, 16, (100, 0.95)),
    ] {
        let single = source
            .read_latency(&same[0], &grant, &pool, lo, hi, MAX)
            .unwrap();
        assert_eq!(side.as_slice(), &[single]);
        assert_eq!(
            side[0].observation,
            Observation::Interval {
                first_ms: lo,
                last_ms: hi - 1,
                count: expected.0,
                quantile: Quantile::Estimated {
                    p99_seconds: expected.1,
                },
            }
        );
    }
    for low in [
        Budget {
            max_queries: 1,
            ..budget
        },
        Budget {
            max_points: 14,
            ..budget
        },
        Budget {
            timeout: Duration::ZERO,
            ..budget
        },
    ] {
        assert_eq!(read(low), Err(Error::Budget));
    }
}

#[test]
fn both_registrations_and_the_final_member_are_checked_before_the_first_pin() {
    let source = rolling();
    let (_root, mut pool, a, c) = pair();
    let mut grant = authorized();
    grant
        .generations
        .insert("service-2", BTreeSet::from(["pod-c"]));
    let first = links(&a, &c);
    pool.fence_tablet(TABLET, Epoch(2)).unwrap();
    let reject = |after: &[LatencyLink<'_>], grant: &Grant<'_>, split| {
        source
            .compare_latency(&first[..1], after, grant, &pool, [11, split, 16], MAX)
            .unwrap_err()
    };
    assert_eq!(reject(&first, &grant, 13), Error::Unavailable);
    assert_eq!(reject(&first, &auth(), 13), Error::Forbidden);
    assert_eq!(reject(&first[..1], &auth(), 13), Error::Forbidden);
    assert_eq!(reject(&[], &grant, 13), Error::InvalidInput);
    for split in [10, 11, 16, 17] {
        assert_eq!(reject(&first, &grant, split), Error::InvalidInput);
    }
    let mut other = links(&a, &c);
    other[1].service_uid = "service-2";
    assert_eq!(reject(&other[1..], &grant, 13), Error::Forbidden);
    other[1].service_uid = "service-1";
    other[1].buckets = &a;
    assert_eq!(reject(&other[1..], &grant, 13), Error::InvalidInput);
}

#[test]
fn unproven_windows_charge_the_complete_escaped_output_including_both_arrays() {
    let source = history();
    let (_root, mut pool, a) = populated();
    pool.fence_tablet(TABLET, Epoch(2)).unwrap();
    let escaped = "\n".repeat(16_384);
    let grant = Grant {
        service: &escaped,
        ..auth()
    };
    let same = &[link(&a)];
    let read = |b| source.compare_latency(same, same, &grant, &pool, [8, 9, 10], b);
    let mut budget = Budget {
        max_queries: 0,
        max_points: 0,
        ..EXACT
    };
    let out = read(budget).unwrap();
    for report in out.before.iter().chain(&out.after) {
        assert_eq!(report.watermark, None);
        assert_gap(report, Gap::UnprovenMembership);
    }
    budget.max_bytes = serde_json::to_vec(&out).unwrap().len();
    assert_eq!(read(budget).unwrap(), out);
    budget.max_bytes -= 1;
    assert_eq!(read(budget), Err(Error::Budget));
}
