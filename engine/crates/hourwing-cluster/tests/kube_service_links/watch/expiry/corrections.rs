// SPDX-License-Identifier: Apache-2.0
//! Hold Watch and flow evidence fixed. Only the committed metric winners change.

use super::*;
use hourwing_tablet_contract::{CommittedReadView, SampleValue};

// Use the unfiltered tablet read, independent of Pod selection and recency.
fn committed_witness(
    pool: &Pool,
    [a, alias, pinned]: [SeriesId; 3],
    seq: TabletSeq,
    expected: [f64; 2],
) -> Option<SeriesId> {
    let fence = pool.tablet_fence_state(TABLET).unwrap();
    let watermark = ReadWatermark::new(fence.installed_epoch, fence.committed_seq);
    assert_eq!(watermark, ReadWatermark::new(Epoch::FIRST, seq));
    let view = pool.open_read_view(TABLET, OWNER.scope, watermark).unwrap();
    let live = |id, ms, origin: TabletSeq, value: f64| {
        let rows = view.query_series_samples(id, range(ms, ms + 1)).unwrap();
        let [row] = rows.as_slice() else {
            panic!("expected one committed winner for {id:?} at {ms}, got {rows:?}");
        };
        assert_eq!((row.series_id, row.timestamp_ms), (id, ms));
        assert_eq!(row.origin.tablet_seq, origin.0);
        let SampleValue::Float(raw) = &row.value else {
            panic!("expected a float");
        };
        assert_eq!(raw.to_bits(), value.to_bits());
        raw.to_bits() != hourwing_promql::STALE_NAN
    };
    // A is another eligible member. C has samples on both sides of the event.
    assert!(live(a, 14, TabletSeq::FIRST, 41.0));
    assert!(live(alias, 13, TabletSeq::FIRST, 13.0));
    assert!(live(alias, 15, TabletSeq::FIRST, 15.0));
    let mut witness = None;
    for (id, value) in [alias, pinned].into_iter().zip(expected) {
        if live(id, 14, seq, value) {
            assert!(witness.replace(id).is_none(), "ambiguous test fixture");
        }
    }
    witness
}

#[test]
fn same_millisecond_corrections_revalidate_the_observed_backend_across_reopen() {
    let (mut services, mut pods) = two_candidates();
    services["watch"] = json!([pair(1100)]);
    pods["watch"] = json!([cut(1100)]);
    let capture = replay(&[services], &[pods]);
    let links = capture.register(&[LOGS, TRACES]).unwrap();
    let mut row = event(14, "svc-a", "pod-a");
    row["backend"] = peer();
    let bytes = input(&row);
    row["backend"] = Value::Null;
    let vip_only = input(&row);
    let source = FlowGrant {
        until_ms: 1100,
        ..FLOW
    };
    let grant = Grant {
        window: range(8, 1100),
        generations: BTreeMap::from([("svc-a", BTreeSet::from(["pod-a", "pod-c"]))]),
        ..auth()
    };
    let denied = Grant {
        window: grant.window,
        ..auth()
    };
    let exact = Budget {
        max_queries: 1,
        max_fanout: 2,
        links: LinkBudget {
            max_samples: 2, // Both C series, including stale winners.
            max_links: 2,
            ..MAX.links
        },
        ..MAX
    };

    let (root, mut pool) = setup();
    let sibling = define(&mut pool, OWNER.scope, &[]);
    let alias = peer_series(&mut pool);
    let pinned = define(
        &mut pool,
        OWNER.scope,
        &[
            ("pod", "peer"),
            ("instance", "192.0.2.9:8080"),
            ("pod_uid", "pod-c"),
        ],
    );
    let ids = [sibling.series_id, alias.series_id, pinned.series_id];
    let [a, c, pinned_c] = ids;
    let stale = f64::from_bits(hourwing_promql::STALE_NAN);
    let mut visible = [1.0, stale];
    let mut seq = TabletSeq::FIRST;
    commit(
        &mut pool,
        vec![sibling, alias, pinned],
        &[
            (a, 14, 41.0),
            (c, 13, 13.0),
            (c, 14, visible[0]),
            (c, 15, 15.0),
            (pinned_c, 14, visible[1]),
        ],
    );

    let check = |pool: &Pool, seq, expected| {
        let witness = committed_witness(pool, ids, seq, expected);
        for ms in [1013, 1014] {
            let resolve = |g: &Grant<'_>, input: &[u8]| {
                links
                    .observed_as_of(ms, 1)
                    .resolve(g, source, pool, input, Signals::Both, exact)
            };
            assert_eq!(resolve(&denied, &bytes), Err(LinkError::Forbidden));
            assert_eq!(resolve(&grant, b"[]"), Err(LinkError::InvalidInput));
            assert_eq!(resolve(&grant, &vip_only), Err(LinkError::Unknown));
            let result = resolve(&grant, &bytes);
            let Some(id) = witness else {
                assert_eq!(result, Err(LinkError::Unknown));
                continue;
            };
            let view = result.unwrap();
            assert_eq!(view.recency.last_observed_ms, 14);
            assert_eq!(view.recency.as_of_ms, ms);
            assert_eq!(view.recency.expires_at_ms, 1014);
            assert_eq!(view.recency.is_recent(), ms < 1014);
            assert_eq!(view.recency.is_expired(), ms >= 1014);
            let plan = view.historical;
            assert_eq!(plan.watermark, ReadWatermark::new(Epoch::FIRST, seq));
            assert!(plan.gaps.is_empty());
            assert_eq!(plan.conditions.len(), 2);
            for (condition, binding) in plan.conditions.iter().zip([LOGS, TRACES]) {
                let link = condition.link;
                assert_eq!(condition.inferred_via, "observed_via_service");
                assert_eq!((condition.service_uid, link.pod_uid), ("svc-a", "pod-c"));
                assert_eq!((link.owner, link.binding), (OWNER, binding));
                assert_eq!(link.window, range(14, 15));
                assert_eq!(
                    (link.confirmed_by.series_id, link.confirmed_by.timestamp_ms),
                    (id, 14)
                );
            }
        }
    };

    // Correct the value, lose the last witness, then restore only the UID-pinned
    // series. A zero is valid evidence. None of these writes renews the event.
    check(&pool, seq, visible);
    for values in [[2.0, stale], [stale, stale], [stale, 0.0]] {
        let rows = [(c, 14, values[0]), (pinned_c, 14, values[1])];
        let next = submit(&mut pool, vec![], &rows).unwrap();
        assert_eq!(pool.tablet_fence_state(TABLET).unwrap().durable_seq, next);
        check(&pool, seq, visible);
        pool.advance_committed_seq(TABLET, Epoch::FIRST, next)
            .unwrap();
        seq = next;
        visible = values;
        check(&pool, seq, visible);
        drop(pool);
        pool = Pool::open(
            RealFs::default(),
            root.path(),
            Arc::new(SimClock::new(1)),
            TabletPoolConfig::default(),
        )
        .unwrap();
        check(&pool, seq, visible);
    }
}
