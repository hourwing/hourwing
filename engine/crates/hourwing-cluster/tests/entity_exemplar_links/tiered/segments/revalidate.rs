// SPDX-License-Identifier: Apache-2.0
//! Correct the Pod history without changing the issued cut. The parent
//! fixture has archived L1, L0, committed staging and a durable suffix.

use super::*;
use hourwing_cluster::entity_links::exemplars::tiered::segments::revalidate::{
    TieredExemplarCandidates, TieredExemplarHost,
};
use hourwing_cluster::entity_links::exemplars::ExemplarLinks;

type Host<'a> = TieredExemplarHost<'a, Mutex<Pool>>;
type Candidates<'a> = TieredExemplarCandidates<'a, 'static, Mutex<Pool>>;

impl Store {
    fn host(&self) -> Host<'_> {
        TieredExemplarHost::new(&self.pool, self.source(), &self.series)
    }

    // Deliberately drop the original registration. Only the newly supplied
    // one can resolve ownership during the recheck.
    fn issue<'a>(&self, host: &'a Host<'_>, request: L1Window) -> Candidates<'a> {
        let links = DataLinks::for_pods(OWNER, &self.history, &[TARGET]).unwrap();
        let registered = links.bind_exemplars(TABLET, &self.series, TARGET).unwrap();
        host.read_candidates(&registered, self.old(), request, BUDGET)
            .unwrap()
    }
}

fn corrected(paths: &[PodPlacement<'_>]) -> EntityHistory {
    EntityHistory::build(OWNER, paths, 1 << 20).unwrap()
}

fn times(batch: &TieredExemplarSegments<'_>) -> Vec<i64> {
    batch
        .plan
        .links
        .iter()
        .map(|r| r.link.confirmed_by.timestamp_ms)
        .collect()
}

#[test]
fn corrected_boundaries_preserve_exact_originals_and_never_add_a_new_witness() {
    let store = with_paths(&[OLD, REUSED, RETURNED]);
    let host = store.host();
    let request = window(3, 9, 41);
    let issued = store.issue(&host, request);
    assert_eq!(times(issued.original()), [10, 15, 19, 30, 35, 39]);
    assert_eq!(store.gets(), 2);
    assert_eq!(
        issued.original(),
        &store.segmented(store.old(), request, BUDGET).unwrap()
    );
    assert_eq!(
        store.read(store.old(), request, BUDGET),
        Err(LinkError::Unknown)
    );

    // 15 is on the new node. 19 belongs to another UID. 20 now
    // belongs to OLD and has the same IDs as 30, but was never issued.
    // 35 is in a gap and 39 is the first millisecond back.
    let history = corrected(&[
        PodPlacement {
            until_ms: Some(15),
            ..OLD
        },
        PodPlacement {
            from_ms: 15,
            until_ms: Some(19),
            node_uid: "node-4",
            ..OLD
        },
        PodPlacement {
            from_ms: 19,
            until_ms: Some(20),
            ..NEW
        },
        PodPlacement {
            from_ms: 20,
            until_ms: Some(35),
            ..RETURNED
        },
        PodPlacement {
            from_ms: 39,
            node_uid: "node-5",
            ..RETURNED
        },
    ]);
    let links = DataLinks::for_pods(OWNER, &history, &[TARGET]).unwrap();
    let copy = store.series.clone();
    let current = links.bind_exemplars(TABLET, &copy, TARGET).unwrap();
    let auth = ExemplarGrant {
        window: request.range,
        ..store.old()
    };
    let before = store.gets();
    let result = host
        .revalidate(&current, Some(auth), request, issued, BUDGET)
        .unwrap();
    assert_eq!(store.gets() - before, 3);
    assert_eq!(store.tier.cache_stats().unwrap().resident_bytes, 0);
    assert_eq!(result.owner, OWNER);
    assert_eq!(result.pod_uid, OLD.pod_uid);
    assert_eq!(result.binding, TARGET);
    assert_eq!(result.window, request.range);
    assert_eq!(result.plan.watermark, request.watermark);
    assert_eq!(times(&result), [10, 15, 30, 39]);
    assert_eq!(
        result.unconfirmed_ranges().collect::<Vec<_>>(),
        [range(9, 10), range(19, 20), range(35, 39), range(40, 41)]
    );
    let raw = store.ordinary(request);
    let expected = [
        (10, 1, TRACE, range(10, 15)),
        (15, 2, L0_TRACE, range(15, 19)),
        (30, 1, OTHER, range(20, 35)),
        (39, 3, OTHER, range(39, 40)),
    ];
    assert_eq!(result.segments().count(), expected.len());
    for ((path, segment), (ts, seq, trace, valid)) in result.segments().zip(expected) {
        assert_eq!(path, valid);
        assert_eq!(segment.len(), 1);
        let witness = &segment[0];
        let point = raw.iter().find(|p| p.timestamp_ms == ts).unwrap();
        assert_eq!(witness.link.owner, OWNER);
        assert_eq!(witness.link.pod_uid, OLD.pod_uid);
        assert_eq!(witness.link.binding, TARGET);
        assert_eq!(witness.link.window, valid);
        assert_eq!(witness.link.confirmed_by.series_id, auth.series_id);
        assert_eq!(witness.link.confirmed_by.timestamp_ms, ts);
        assert_eq!(witness.origin, point.origin);
        assert_eq!(witness.origin.tablet_seq, seq);
        assert_eq!(witness.trace_id.as_ref(), trace);
        assert_eq!(witness.span_id.as_ref(), SPAN);
    }
    let all = current
        .read_tiered_segments(auth, &store.pool, request, store.source(), BUDGET)
        .unwrap();
    assert_eq!(times(&all), [10, 15, 20, 30, 39]);
}

#[test]
fn all_withdrawn_is_distinct_from_no_current_evidence_and_from_a_failed_read() {
    let store = with_paths(&[OLD, REUSED, RETURNED]);
    let host = store.host();
    let request = window(3, 10, 40);
    let check = |paths: &[PodPlacement<'_>]| {
        let batch = store.issue(&host, request);
        let history = corrected(paths);
        let links = DataLinks::for_pods(OWNER, &history, &[TARGET]).unwrap();
        let current = links.bind_exemplars(TABLET, &store.series, TARGET).unwrap();
        let before = store.gets();
        let result = host.revalidate(&current, Some(store.old()), request, batch, BUDGET);
        (result, store.gets() - before)
    };
    let (result, gets) = check(&[PodPlacement {
        pod_uid: OLD.pod_uid,
        ..REUSED
    }]);
    let withdrawn = result.unwrap();
    assert_eq!(gets, 1);
    assert!(withdrawn.plan.links.is_empty());
    assert_eq!(
        withdrawn.segments().map(|(r, _)| r).collect::<Vec<_>>(),
        [range(20, 30)]
    );
    for path in [
        PodPlacement { from_ms: 10, ..NEW },
        PodPlacement {
            from_ms: 40,
            until_ms: None,
            ..OLD
        },
    ] {
        assert_eq!(check(&[path]), (Err(LinkError::Unknown), 0));
    }
}

#[test]
fn a_previously_empty_batch_stays_empty_when_a_gap_is_filled() {
    let store = with_paths(&[PodPlacement {
        until_ms: Some(19),
        ..OLD
    }]);
    let host = store.host();
    let request = window(3, 16, 20);
    let issued = store.issue(&host, request);
    assert!(issued.original().plan.links.is_empty());
    let history = corrected(&[OLD]);
    let links = DataLinks::for_pods(OWNER, &history, &[TARGET]).unwrap();
    let current = links.bind_exemplars(TABLET, &store.series, TARGET).unwrap();
    let auth = store.old();
    let fresh = current
        .read_tiered_segments(auth, &store.pool, request, store.source(), BUDGET)
        .unwrap();
    assert_eq!(times(&fresh), [19]);
    let before = store.gets();
    let result = host
        .revalidate(&current, Some(auth), request, issued, BUDGET)
        .unwrap();
    assert_eq!(store.gets(), before + 1);
    assert!(result.plan.links.is_empty());
    assert!(result.unconfirmed_ranges().next().is_none());
}

#[test]
fn current_grant_binding_full_definition_and_original_request_are_required_before_get() {
    let store = with_paths(&[OLD, REUSED, RETURNED]);
    let host = store.host();
    let request = window(3, 10, 40);
    let auth = store.old();
    let links = DataLinks::for_pods(OWNER, &store.history, &[TARGET]).unwrap();
    let registered = links.bind_exemplars(TABLET, &store.series, TARGET).unwrap();
    let reject = |current: &ExemplarLinks<'_>, grant, window, error| {
        let batch = store.issue(&host, request);
        let before = store.gets();
        assert_eq!(
            host.revalidate(current, grant, window, batch, BUDGET),
            Err(error)
        );
        assert_eq!(store.gets(), before);
    };
    for grant in [
        None,
        Some(grant(auth.series_id, NEW.pod_uid)),
        Some(ExemplarGrant {
            window: range(10, 39),
            ..auth
        }),
        Some(ExemplarGrant {
            owner: FOREIGN,
            ..auth
        }),
        Some(ExemplarGrant {
            tablet: TabletId(2),
            ..auth
        }),
        Some(ExemplarGrant {
            series_id: store.sibling.series_id,
            ..auth
        }),
    ] {
        reject(&registered, grant, request, LinkError::Forbidden);
    }
    for changed in [window(3, 10, 20), window(3, 9, 40)] {
        reject(&registered, Some(auth), changed, LinkError::Forbidden);
    }
    let tenant = EntityScope {
        namespace: "test",
        ..OWNER
    };
    let history = EntityHistory::build(
        tenant,
        &[PodPlacement {
            owner: tenant,
            ..OLD
        }],
        1 << 20,
    )
    .unwrap();
    let foreign = DataLinks::for_pods(tenant, &history, &[TARGET]).unwrap();
    let other = foreign
        .bind_exemplars(TABLET, &store.series, TARGET)
        .unwrap();
    reject(
        &other,
        Some(ExemplarGrant {
            owner: tenant,
            ..auth
        }),
        request,
        LinkError::Forbidden,
    );
    reject(
        &registered,
        Some(auth),
        window(4, 10, 40),
        LinkError::Unavailable,
    );
    for binding in [traces(8, false, 20), traces(7, false, 19)] {
        let links = DataLinks::for_pods(OWNER, &store.history, &[binding]).unwrap();
        let other = links
            .bind_exemplars(TABLET, &store.series, binding)
            .unwrap();
        reject(&other, Some(auth), request, LinkError::Forbidden);
    }
    let mut renamed = store.series.clone();
    let job = renamed
        .canonical_labels
        .iter_mut()
        .find(|l| l.name == "job")
        .unwrap();
    job.value = "backend".into();
    for def in [
        renamed,
        SeriesDef {
            first_origin: OriginSeq::new(Epoch::FIRST, TabletSeq(2), 0),
            ..store.series.clone()
        },
    ] {
        let other = links.bind_exemplars(TABLET, &def, TARGET).unwrap();
        reject(&other, Some(auth), request, LinkError::Forbidden);
    }
}

#[test]
fn equal_manifests_receipts_series_and_ids_cannot_authorize_another_source() {
    let store = with_paths(&[OLD, RETURNED]);
    let replica = Store::new(TRACE);
    let host = store.host();
    let request = window(3, 10, 40);
    let links = DataLinks::for_pods(OWNER, &store.history, &[TARGET]).unwrap();
    let current = links.bind_exemplars(TABLET, &store.series, TARGET).unwrap();
    assert_eq!(store.series, replica.series);
    assert_eq!(store.receipts, replica.receipts);
    assert_eq!(
        store.pool.lock().manifest_seq(),
        replica.pool.lock().manifest_seq()
    );
    for other in [
        store.host(), // even a freshly constructed host for the same handles
        replica.host(),
        TieredExemplarHost::new(&store.pool, replica.source(), &store.series),
    ] {
        let batch = store.issue(&host, request);
        let before = store.gets();
        assert_eq!(
            other.revalidate(&current, Some(store.old()), request, batch, BUDGET),
            Err(LinkError::Forbidden)
        );
        assert_eq!(store.gets(), before);
        assert_eq!(replica.gets(), 0);
    }

    // Reusing the host object and mutex does not prove a live pool either.
    let batch = store.issue(&host, request);
    let before = store.gets();
    std::mem::swap(&mut *store.pool.lock(), &mut *replica.pool.lock());
    assert_eq!(
        host.revalidate(&current, Some(store.old()), request, batch, BUDGET),
        Err(LinkError::Unavailable)
    );
    assert_eq!(store.gets(), before);
    assert_eq!(replica.gets(), 0);
}

#[test]
fn changes_at_the_pool_or_at_the_committed_cut_are_not_history_corrections() {
    for commit in [false, true] {
        let store = with_paths(&[OLD, RETURNED]);
        let host = store.host();
        let request = window(3, 10, 40);
        let batch = store.issue(&host, request);
        let before = store.gets();
        let links = DataLinks::for_pods(OWNER, &store.history, &[TARGET]).unwrap();
        let current = links.bind_exemplars(TABLET, &store.series, TARGET).unwrap();
        if commit {
            store
                .pool
                .lock()
                .advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq(4))
                .unwrap();
        } else {
            let mut guard = store.pool.lock();
            let id = guard.l0_part_ids(TABLET).unwrap()[0];
            guard.sim_step_compact_l0_to_l1(id).unwrap();
        }
        assert_eq!(
            host.revalidate(&current, Some(store.old()), request, batch, BUDGET),
            Err(LinkError::Unavailable)
        );
        assert_eq!(store.gets(), before);
    }
}

#[test]
fn conflict_revealed_only_by_the_new_history_discards_the_first_placement() {
    let store = Store::new(TRACE);
    let id = store.series.series_id;
    // The conflict at 30 is committed before either read, initially outside
    // OLD's placement. No new link could be kept there even without conflict.
    write(
        &mut store.pool.lock(),
        vec![],
        &[],
        vec![exemplar(id, 30, TRACE)],
        true,
    );
    let host = store.host();
    let request = window(5, 10, 40);
    let issued = store.issue(&host, request);
    assert_eq!(times(issued.original()), [10, 15, 18, 19]);
    assert_eq!(store.gets(), 1);
    let history = corrected(&[OLD, RETURNED]);
    let links = DataLinks::for_pods(OWNER, &history, &[TARGET]).unwrap();
    let current = links.bind_exemplars(TABLET, &store.series, TARGET).unwrap();
    assert_eq!(
        host.revalidate(&current, Some(store.old()), request, issued, BUDGET),
        Err(LinkError::Unknown)
    );
    assert_eq!(store.gets(), 3);
}

#[test]
fn a_bad_second_get_is_a_failed_reread_even_after_a_good_prefix() {
    let store = with_paths(&[OLD, RETURNED]);
    let other = Store::new(OTHER);
    let pool = Interleave {
        store: &store,
        after_gets: 3, // two at issue, then one under corrected ownership
        locks: Cell::new(0),
        change: Change::WrongObject(&other),
    };
    let host = TieredExemplarHost::new(&pool, store.source(), &store.series);
    let request = window(3, 10, 40);
    let links = DataLinks::for_pods(OWNER, &store.history, &[TARGET]).unwrap();
    let old = links.bind_exemplars(TABLET, &store.series, TARGET).unwrap();
    let issued = host
        .read_candidates(&old, store.old(), request, BUDGET)
        .unwrap();
    assert_eq!(store.gets(), 2);
    let history = corrected(&[
        PodPlacement {
            until_ms: Some(19),
            ..OLD
        },
        RETURNED,
    ]);
    let links = DataLinks::for_pods(OWNER, &history, &[TARGET]).unwrap();
    let current = links.bind_exemplars(TABLET, &store.series, TARGET).unwrap();
    assert_eq!(
        host.revalidate(&current, Some(store.old()), request, issued, BUDGET),
        Err(LinkError::Unavailable)
    );
    assert_eq!(store.gets(), 4);
    assert!(pool.locks.get() >= 2);
    assert!(!store.ordinary(window(3, 30, 40)).is_empty());
}

#[test]
fn one_shared_budget_includes_the_candidates_and_every_link_before_intersection() {
    let store = with_paths(&[OLD, RETURNED]);
    let host = store.host();
    let request = window(3, 10, 40);
    let history = corrected(&[PodPlacement {
        until_ms: Some(40),
        ..OLD
    }]);
    let links = DataLinks::for_pods(OWNER, &history, &[TARGET]).unwrap();
    let current = links.bind_exemplars(TABLET, &store.series, TARGET).unwrap();
    let recheck = |budget| {
        let batch = store.issue(&host, request);
        let before = store.gets();
        let result = host.revalidate(&current, Some(store.old()), request, batch, budget);
        (result, store.gets() - before)
    };
    let initial = store.issue(&host, request);
    assert_eq!(initial.original().plan.links.len(), 6);
    let slots = initial.original().plan.links.capacity();
    drop(initial);
    let identity = OWNER.namespace.len() + OWNER.cluster.unwrap().len() + OLD.pod_uid.len();
    let slot = size_of::<ExemplarLink<'_>>() + identity + TRACE.len() + SPAN.len();
    // Two old placements and one new placement. 20 has become eligible,
    // so the full reread costs seven links despite only six survivors.
    let mut exact = BUDGET;
    exact.links.max_links = 6 + 7;
    exact.links.max_scanned = 6 + 12;
    exact.limits.max_selected_rows = 6 + 12;
    exact.links.max_output_bytes = size_of::<Candidates<'_>>()
        + size_of::<TieredExemplarSegments<'_>>()
        + 2 * identity
        + 3 * size_of::<TimeRange>()
        + (slots + 7) * slot;
    exact.index.max_catalog_parts = 1;
    let (result, gets) = recheck(exact);
    assert_eq!(gets, 1);
    assert_eq!(times(&result.unwrap()), [10, 15, 19, 30, 35, 39]);

    let mut short = exact;
    short.links.max_links -= 1;
    assert_eq!(recheck(short), (Err(LinkError::Budget), 1));
    short = exact;
    short.links.max_output_bytes -= 1;
    assert_eq!(recheck(short), (Err(LinkError::Budget), 1));
    short = exact;
    short.links.max_scanned -= 1;
    assert_eq!(recheck(short), (Err(LinkError::Budget), 0));
    short = exact;
    short.limits.max_selected_rows -= 1;
    assert_eq!(recheck(short), (Err(LinkError::Budget), 0));
    short = exact;
    short.links.timeout = Duration::ZERO;
    assert_eq!(recheck(short), (Err(LinkError::Budget), 0));
    short = exact;
    short.links.max_links = 5;
    assert_eq!(recheck(short), (Err(LinkError::Budget), 0));
    short = exact;
    short.links.max_output_bytes = size_of::<Candidates<'_>>();
    assert_eq!(recheck(short), (Err(LinkError::Budget), 0));
}
