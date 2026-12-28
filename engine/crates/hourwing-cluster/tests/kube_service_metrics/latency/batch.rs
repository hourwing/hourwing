// SPDX-License-Identifier: Apache-2.0

use super::*;

const BOTH: Budget = Budget {
    max_endpoints: 2,
    max_queries: 2,
    max_points: 18,
    ..MAX
};
const PEER: [(&str, &str); 4] = [
    ("pod_uid", "pod-c"),
    ("pod", "peer"),
    ("instance", "192.0.2.9:8080"),
    ("counter_run", "peer-run"),
];

pub(super) fn authorized() -> Grant<'static> {
    let mut grant = auth();
    grant
        .generations
        .get_mut("service-1")
        .unwrap()
        .insert("pod-c");
    grant
}

pub(super) fn links<'a>(a: &'a Buckets, c: &'a Buckets) -> [LatencyLink<'a>; 2] {
    [
        LatencyLink {
            period_ms: 1,
            phase_ms: 0,
            ..link(a)
        },
        LatencyLink {
            pod_uid: "pod-c",
            counter_run: "peer-run",
            period_ms: 1,
            phase_ms: 0,
            ..link(c)
        },
    ]
}

// Both Pods exist throughout, but only [13,16) certifies both as members.
// Leave the peer's middle scrape for a separate commit.
pub(super) fn pair() -> (tempfile::TempDir, Pool, Buckets, Buckets) {
    let (root, mut pool) = setup();
    let (mut defs, a) = histogram(&mut pool, &[]);
    let peer = LE.map(|le| series(&mut pool, le, &PEER));
    let c = std::array::from_fn(|i| Bucket {
        le: LE[i],
        series_id: peer[i].series_id,
    });
    defs.extend(peer);
    let mut points = rows(&a, &[(11, [0.; 3]), (12, [10.; 3])]);
    points.extend(rows(
        &a,
        &[(13, SCRAPES[0].1), (14, SCRAPES[1].1), (15, SCRAPES[2].1)],
    ));
    points.extend(rows(&c, &[(11, [0.; 3]), (13, [0.; 3]), (15, [200.; 3])]));
    write(&mut pool, defs, &points, true);
    (root, pool, a, c)
}

fn estimate(count: u64, p99_seconds: f64) -> Observation {
    Observation::Interval {
        first_ms: 13,
        last_ms: 15,
        count,
        quantile: Quantile::Estimated { p99_seconds },
    }
}

#[test]
fn gaps_are_local_and_each_committed_histogram_matches_its_single_read() {
    let source = rolling();
    let grant = authorized();
    let (_root, mut pool, a, c) = pair();
    let mut links = links(&a, &c);
    links.reverse();
    let read_both = |pool: &Pool| {
        let reports = source
            .read_latency_batch(&links, &grant, pool, 13, 16, BOTH)
            .unwrap();
        assert_eq!(reports.len(), 2);
        for (report, link) in reports.iter().zip(&links) {
            let single = source
                .read_latency(link, &grant, pool, 13, 16, MAX)
                .unwrap();
            assert_eq!(*report, single);
        }
        reports
    };
    let before = read_both(&pool);
    assert_gap(&before[0], Gap::MissingScrape);
    assert_eq!(before[0].buckets[0].samples.len(), 2);
    assert_eq!(before[1].observation, estimate(100, 0.95));
    write(&mut pool, vec![], &rows(&c, &[(14, [50.; 3])]), false);
    assert_eq!(read_both(&pool), before);
    pool.advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq(2))
        .unwrap();
    let after = read_both(&pool);
    let watermark = ReadWatermark::new(Epoch::FIRST, TabletSeq(2));
    assert!(after.iter().all(|r| r.watermark == Some(watermark)));
    assert_eq!(after[1].buckets, before[1].buckets);
    assert_eq!(after[0].observation, estimate(200, 0.495));

    let early = source
        .read_latency_batch(&links, &grant, &pool, 11, 13, BOTH)
        .unwrap();
    assert_gap(&early[0], Gap::UnprovenMembership);
    assert_eq!(early[0].watermark, None);
    assert!(early[0].buckets.iter().all(|b| b.samples.is_empty()));
    assert!(matches!(
        early[1].observation,
        Observation::Interval { count: 10, .. }
    ));
}

#[test]
fn preflight_rejects_reuse_mixed_identity_and_last_revocation_before_any_pin() {
    let source = rolling();
    let (_root, mut pool, a, c) = pair();
    let mut grant = authorized();
    grant
        .generations
        .insert("service-2", BTreeSet::from(["pod-c"]));
    pool.fence_tablet(TABLET, Epoch(2)).unwrap();
    let reject = |links: &[LatencyLink<'_>], grant: &Grant<'_>| {
        source
            .read_latency_batch(links, grant, &pool, 11, 13, BOTH)
            .unwrap_err()
    };
    // The history plan alone would only check pod-a in this window.
    assert_eq!(reject(&links(&a, &c), &grant), Error::Unavailable);
    assert_eq!(reject(&links(&a, &c), &auth()), Error::Forbidden);
    assert_eq!(reject(&[], &grant), Error::InvalidInput);
    let mut repeated = links(&a, &c);
    repeated[1].pod_uid = "pod-a";
    assert_eq!(reject(&repeated, &grant), Error::InvalidInput);
    let mut shared = c;
    shared[1] = a[1];
    assert_eq!(reject(&links(&a, &shared), &grant), Error::InvalidInput);
    let mut mixed = links(&a, &c);
    mixed[1].service_uid = "service-2";
    assert_eq!(reject(&mixed, &grant), Error::Forbidden);
    mixed[1].service_uid = "service-1";
    mixed[1].owner.scope = ScopeId(3);
    assert_eq!(reject(&mixed, &grant), Error::Forbidden);
    mixed[1].owner = OWNER;
    mixed[1].tablet = TabletId(99);
    assert_eq!(reject(&mixed, &grant), Error::Forbidden);
    mixed[1].tablet = TABLET;
    mixed[1].metric = "other_seconds_bucket";
    assert_eq!(reject(&mixed, &grant), Error::Forbidden);
    mixed[1].metric = LATENCY;
    mixed[1].buckets = &c[..2];
    assert_eq!(reject(&mixed, &grant), Error::InvalidInput);
}

#[test]
fn one_limit_for_the_entire_batch_even_on_a_late_failure() {
    let source = rolling();
    let grant = authorized();
    let (_root, mut pool, a, c) = pair();
    let links = links(&a, &c);
    write(&mut pool, vec![], &rows(&c, &[(14, [50.; 3])]), true);
    let read =
        |pool: &Pool, budget| source.read_latency_batch(&links, &grant, pool, 13, 16, budget);
    assert_eq!(read(&pool, BOTH).unwrap().len(), 2);
    for budget in [
        Budget {
            max_points: 17,
            ..BOTH
        },
        Budget {
            max_queries: 1,
            ..BOTH
        },
        Budget {
            timeout: Duration::ZERO,
            ..BOTH
        },
    ] {
        assert_eq!(read(&pool, budget), Err(Error::Budget));
    }
    // A conflicting UID only encountered on the last scan discards pod-a too.
    let mut labels = PEER.to_vec();
    labels.push(("k8s.pod.uid", "other"));
    let bad = series(&mut pool, "1", &labels);
    let id = bad.series_id;
    write(&mut pool, vec![bad], &[(id, 15, 1.)], true);
    assert_eq!(read(&pool, MAX), Err(Error::Forbidden));
}

#[test]
fn unproven_members_still_cost_batch_slots_and_exact_encoded_bytes() {
    let source = rolling();
    let (_root, mut pool, a, c) = pair();
    pool.fence_tablet(TABLET, Epoch(2)).unwrap();
    let links = links(&a, &c);
    let escaped = "\n".repeat(16_384);
    let grant = Grant {
        service: &escaped,
        ..authorized()
    };
    let read = |budget| source.read_latency_batch(&links, &grant, &pool, 8, 9, budget);
    let mut budget = Budget {
        max_queries: 0,
        max_points: 0,
        ..BOTH
    };
    let reports = read(budget).unwrap();
    assert!(reports.iter().all(|r| r.watermark.is_none()));
    budget.max_endpoints = 1;
    assert_eq!(read(budget), Err(Error::Budget));
    budget.max_endpoints = 2;
    budget.max_bytes = serde_json::to_vec(&reports).unwrap().len();
    assert_eq!(read(budget).unwrap(), reports);
    budget.max_bytes -= 1;
    assert_eq!(read(budget), Err(Error::Budget));
}
