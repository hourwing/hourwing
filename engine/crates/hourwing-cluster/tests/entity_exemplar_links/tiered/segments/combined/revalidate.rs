// SPDX-License-Identifier: Apache-2.0
//! Recheck both columns against the original real pool at the same cut.

use super::*;
use hourwing_cluster::entity_links::exemplars::tiered::segments::combined::revalidate::{
    TieredCombinedCandidates, TieredCombinedHost,
};

fn request() -> L1Window {
    window(6, 9, 46)
}

impl Fixture {
    fn registrations<'a>(&'a self, links: &'a DataLinks<'_>) -> [ExemplarLinks<'a>; 2] {
        [&self.second, &self.store.series]
            .map(|series| links.bind_exemplars(TABLET, series, TARGET).unwrap())
    }

    // Drop the original registrations and both policy lists before recheck.
    fn issue<'a, L: SharedPoolLock<RealFs, SimClock>>(
        &self,
        host: &'a TieredCombinedHost<'_, L>,
    ) -> TieredCombinedCandidates<'a, 'static, L> {
        let links = DataLinks::for_pods(OWNER, &self.store.history, &[TARGET]).unwrap();
        let [b, a] = self.registrations(&links);
        let grants = self.grants(OLD.pod_uid, &placements());
        host.read_candidates::<SimClock>(&[&b, &a], OLD.pod_uid, &grants, request(), LIMITS)
            .unwrap()
    }
}

#[test]
fn unchanged_reread_preserves_both_columns_origins_order_and_empty_placements() {
    let f = Fixture::new();
    let store = &f.store;
    let defs = [&f.second, &store.series];
    let host = TieredCombinedHost::new(&store.pool, store.source(), &defs);
    let batch = f.issue(&host);
    assert_eq!(store.gets(), 4);
    let uid = OLD.pod_uid;
    let grants = f.grants(uid, &[request()]);
    let baseline = f
        .read(&store.pool, uid, &grants, request(), LIMITS)
        .unwrap();
    assert_eq!(batch.original(), &baseline);

    let links = DataLinks::for_pods(OWNER, &store.history, &[TARGET]).unwrap();
    let [b, a] = f.registrations(&links);
    let before = store.gets();
    let mut exact = LIMITS;
    exact.links.max_links = 20; // ten issued, ten read again
    let out = host.revalidate(&[&b, &a], &grants, batch, exact).unwrap();
    assert_eq!(store.gets() - before, 4);
    assert_eq!((out.owner(), out.pod_uid()), (OWNER, uid));
    assert_eq!(out.window().range, baseline.window);
    assert_eq!(out.window().watermark, baseline.watermark);
    assert_eq!(out.window().tablet_id, TABLET);
    assert_eq!(out.manifest_seq(), baseline.manifest_seq);
    assert_eq!(out.directory_reset_gen(), baseline.directory_reset_gen);
    assert!(out.unconfirmed_ranges().eq(baseline.unconfirmed_ranges()));
    assert_eq!(out.segments().len(), 3);
    for ((range, batch), (expected, old)) in out.segments().zip(baseline.segments()) {
        assert_eq!((range, batch.l1()), (expected, old.l1));
        assert_eq!(batch.sources().len(), 2);
        for ((id, binding, rows, refs), (prior, target, samples, links)) in
            batch.sources().zip(old.sources())
        {
            assert_eq!((id, binding), (prior, target));
            assert!(rows.eq(samples));
            assert!(refs.eq(links));
        }
    }
}

#[test]
fn changed_history_withdraws_each_column_independently_and_never_backfills_new_witnesses() {
    let f = Fixture::new();
    let store = &f.store;
    let defs = [&f.second, &store.series];
    let host = TieredCombinedHost::new(&store.pool, store.source(), &defs);
    let issued = f.issue(&host);
    let first = issued.original().segments().next().unwrap().1;
    assert!(first.sources().all(|(_, _, rows, refs)| {
        rows[0].timestamp_ms == 11 && refs[0].link.confirmed_by.timestamp_ms == 10
    }));
    // The address changes hands at 11. A new placement merges the end of
    // the first old one with part of the second, including 20 and 21 that
    // were not issued. Both columns lose 35 to a gap. The last path is empty.
    let history = EntityHistory::build(
        OWNER,
        &[
            PodPlacement {
                until_ms: Some(11),
                ..OLD
            },
            PodPlacement {
                from_ms: 11,
                until_ms: Some(19),
                ..NEW
            },
            PodPlacement {
                from_ms: 19,
                until_ms: Some(35),
                ..RETURNED
            },
            PodPlacement {
                from_ms: 39,
                node_uid: "node-5",
                ..RETURNED
            },
            EMPTY,
        ],
        1 << 20,
    )
    .unwrap();
    let links = DataLinks::for_pods(OWNER, &history, &[TARGET]).unwrap();
    let [b, a] = f.registrations(&links);
    let current = [
        window(6, 10, 11),
        window(6, 19, 35),
        window(6, 39, 40),
        window(6, 42, 45),
    ];
    let grants = f.grants(OLD.pod_uid, &current);
    let fresh = ExemplarLinks::read_tiered_segments_combined(
        &[&b, &a],
        OLD.pod_uid,
        &grants,
        &store.pool,
        request(),
        store.source(),
        LIMITS,
    )
    .unwrap();
    let middle = fresh.segments().nth(1).unwrap().1;
    for ((_, _, samples, refs), added) in middle.sources().zip([21, 20]) {
        assert!(samples.iter().any(|s| s.timestamp_ms == 20));
        assert!(refs
            .iter()
            .any(|r| r.link.confirmed_by.timestamp_ms == added));
    }
    let before = store.gets();
    let out = host.revalidate(&[&b, &a], &grants, issued, LIMITS).unwrap();
    assert!(store.gets() > before);
    assert_eq!(
        out.unconfirmed_ranges().collect::<Vec<_>>(),
        [
            range(9, 10),
            range(11, 19),
            range(35, 39),
            range(40, 42),
            range(45, 46)
        ]
    );
    assert_eq!(out.segments().len(), current.len());
    let mut times = [Vec::new(), Vec::new()];
    for ((range, batch), expected) in out.segments().zip(current) {
        assert_eq!(range, expected.range);
        assert_eq!(batch.sources().len(), 2);
        for (i, (id, binding, rows, refs)) in batch.sources().enumerate() {
            assert_eq!((id, binding), (defs[i].series_id, TARGET));
            let samples: Vec<_> = rows
                .map(|s| (s.timestamp_ms, s.origin.tablet_seq))
                .collect();
            if range.min_ts == 19 {
                assert_eq!(samples, [(31, [5, 6][i])]);
            } else {
                assert!(samples.is_empty());
            }
            for r in refs {
                assert_eq!(r.link.window, range);
                assert_eq!(r.link.pod_uid, OLD.pod_uid);
                assert_eq!(r.link.confirmed_by.series_id, id);
                times[i].push(r.link.confirmed_by.timestamp_ms);
            }
        }
    }
    assert_eq!(times[0], [10, 30]);
    assert_eq!(times[1], [10, 19, 30, 39]);

    // The original policies miss part of the newly confirmed 19..35 path.
    let old_grants = f.grants(OLD.pod_uid, &placements());
    let issued = f.issue(&host);
    let before = store.gets();
    assert_eq!(
        host.revalidate(&[&b, &a], &old_grants, issued, LIMITS)
            .err(),
        Some(LinkError::Forbidden)
    );
    assert_eq!(store.gets(), before);
    // Six survivors would fit beside the ten candidates, but the complete
    // reread also has to budget the two newly visible witnesses at 20/21.
    let mut short = LIMITS;
    short.links.max_links = 16;
    assert_eq!(
        host.revalidate(&[&b, &a], &grants, f.issue(&host), short)
            .err(),
        Some(LinkError::Budget)
    );
}

#[test]
fn newly_confirmed_gap_can_be_empty_but_no_current_placement_is_unknown() {
    let f = Fixture::new();
    let store = &f.store;
    let defs = [&f.second, &store.series];
    let host = TieredCombinedHost::new(&store.pool, store.source(), &defs);
    let grants = f.grants(OLD.pod_uid, &[request()]);
    for uid in [OLD.pod_uid, NEW.pod_uid] {
        let issued = f.issue(&host);
        let path = PodPlacement {
            pod_uid: uid,
            ..REUSED
        };
        let history = EntityHistory::build(OWNER, &[path], 1 << 20).unwrap();
        let links = DataLinks::for_pods(OWNER, &history, &[TARGET]).unwrap();
        let [b, a] = f.registrations(&links);
        let before = store.gets();
        let result = host.revalidate(&[&b, &a], &grants, issued, LIMITS);
        if uid == NEW.pod_uid {
            assert_eq!(result.err(), Some(LinkError::Unknown));
            assert_eq!(store.gets(), before);
        } else {
            let out = result.unwrap();
            assert!(store.gets() > before);
            assert_eq!(out.segments().len(), 1);
            let (covered, batch) = out.segments().next().unwrap();
            assert_eq!(covered, range(20, 30));
            assert!(batch
                .sources()
                .all(|(_, _, mut rows, mut refs)| rows.next().is_none() && refs.next().is_none()));
            assert_eq!(
                out.unconfirmed_ranges().collect::<Vec<_>>(),
                [range(9, 20), range(30, 46)]
            );
        }
    }
}

#[test]
fn replacement_uid_either_revocation_or_changed_registration_rejects_before_any_get() {
    let f = Fixture::new();
    let store = &f.store;
    let defs = [&f.second, &store.series];
    let host = TieredCombinedHost::new(&store.pool, store.source(), &defs);
    let links = DataLinks::for_pods(OWNER, &store.history, &[TARGET]).unwrap();
    let [b, a] = f.registrations(&links);
    let deny = |registrations: &[&ExemplarLinks<'_>], grants: &Grants| {
        let issued = f.issue(&host);
        let before = store.gets();
        assert_eq!(
            host.revalidate(registrations, grants, issued, LIMITS).err(),
            Some(LinkError::Forbidden)
        );
        assert_eq!(store.gets(), before);
    };
    deny(&[&b, &a], &f.grants(NEW.pod_uid, &[request()]));
    for change in 0..5 {
        let mut grants = f.grants(OLD.pod_uid, &placements());
        let last = grants.get_mut(&store.series.series_id).unwrap();
        match change {
            0 => last.samples.clear(),
            1 => last.exemplars.clear(),
            // Even the empty last placement requires both grants.
            2 => last.samples.truncate(2),
            3 => last.exemplars.truncate(2),
            _ => last.exemplars[2].pod_uid = NEW.pod_uid,
        }
        deny(&[&b, &a], &grants);
    }
    let grants = f.grants(OLD.pod_uid, &[request()]);
    deny(&[&a, &b], &grants);
    let other = traces(7, false, 19);
    let changed = DataLinks::for_pods(OWNER, &store.history, &[other]).unwrap();
    let target = changed
        .bind_exemplars(TABLET, &store.series, other)
        .unwrap();
    deny(&[&b, &target], &grants);
    let mut def = store.series.clone();
    def.first_origin.ordinal += 1;
    let renamed = links.bind_exemplars(TABLET, &def, TARGET).unwrap();
    deny(&[&b, &renamed], &grants);
}

#[test]
fn reusing_a_host_or_a_mutex_cannot_hide_a_different_live_pool() {
    let f = Fixture::new();
    let replica = Fixture::new();
    let store = &f.store;
    let other = &replica.store;
    assert_eq!(store.series, other.series);
    assert_eq!(f.second, replica.second);
    assert_eq!(store.receipts, other.receipts);
    assert_eq!(
        store.pool.lock().manifest_seq(),
        other.pool.lock().manifest_seq()
    );
    let defs = [&f.second, &store.series];
    let host = TieredCombinedHost::new(&store.pool, store.source(), &defs);
    let links = DataLinks::for_pods(OWNER, &store.history, &[TARGET]).unwrap();
    let [b, a] = f.registrations(&links);
    let grants = f.grants(OLD.pod_uid, &[request()]);
    let issued = f.issue(&host);
    let before = store.gets();
    let replacement = TieredCombinedHost::new(&store.pool, other.source(), &defs);
    assert_eq!(
        replacement
            .revalidate(&[&b, &a], &grants, issued, LIMITS)
            .err(),
        Some(LinkError::Forbidden)
    );
    assert_eq!(store.gets(), before);
    let issued = f.issue(&host);
    let before = store.gets();
    std::mem::swap(&mut *store.pool.lock(), &mut *other.pool.lock());
    assert_eq!(
        host.revalidate(&[&b, &a], &grants, issued, LIMITS).err(),
        Some(LinkError::Unavailable)
    );
    assert_eq!(store.gets(), before);
    assert_eq!(other.gets(), 0);
}

#[test]
fn swap_after_the_last_empty_reread_invalidates_the_entire_intersection() {
    let f = Fixture::new();
    let other = Fixture::new();
    let store = &f.store;
    let pool = Interleave {
        store,
        after_gets: 8, // four at issue and four on reread
        locks: Cell::new(0),
        change: Change::Swap(&other.store, 8),
    };
    let defs = [&f.second, &store.series];
    let host = TieredCombinedHost::new(&pool, store.source(), &defs);
    let issued = f.issue(&host);
    let links = DataLinks::for_pods(OWNER, &store.history, &[TARGET]).unwrap();
    let [b, a] = f.registrations(&links);
    let grants = f.grants(OLD.pod_uid, &[request()]);
    assert_eq!(
        host.revalidate(&[&b, &a], &grants, issued, LIMITS).err(),
        Some(LinkError::Unavailable)
    );
    assert_eq!((store.gets(), pool.locks.get()), (8, 8));
}

#[test]
fn candidates_and_the_full_reread_share_both_storage_and_scan_limits() {
    let f = Fixture::new();
    let store = &f.store;
    let defs = [&f.second, &store.series];
    let host = TieredCombinedHost::new(&store.pool, store.source(), &defs);
    let links = DataLinks::for_pods(OWNER, &store.history, &[TARGET]).unwrap();
    let [b, a] = f.registrations(&links);
    let grants = f.grants(OLD.pod_uid, &[request()]);
    for change in 0..6 {
        let issued = f.issue(&host);
        let before = store.gets();
        let mut short = LIMITS;
        match change {
            // Five samples and ten links held by the original.
            0 => short.links.max_scanned = 15,
            1 => short.limits.max_selected_rows = 15,
            2 => short.limits.max_payload_bytes /= 2,
            3 => short.links.max_output_bytes /= 2,
            4 => short.links.timeout = Duration::ZERO,
            _ => short.links.max_links = 19,
        }
        assert_eq!(
            host.revalidate(&[&b, &a], &grants, issued, short).err(),
            Some(LinkError::Budget)
        );
        if change != 5 {
            assert_eq!(store.gets(), before);
        }
    }
}
