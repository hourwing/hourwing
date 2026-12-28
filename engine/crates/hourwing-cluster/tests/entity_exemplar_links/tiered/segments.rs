// SPDX-License-Identifier: Apache-2.0
//! One real archived part, one L0 and a committed prefix of staged exemplars.
//! The same physical series has no Pod label and no sample points.

#[path = "segments/combined.rs"]
mod combined;
#[path = "segments/revalidate.rs"]
mod revalidate;

use super::*;
use hourwing_cluster::entity_links::exemplars::tiered::segments::TieredExemplarSegments;
use std::cell::Cell;

const REUSED: PodPlacement<'static> = PodPlacement {
    from_ms: 20,
    until_ms: Some(30),
    ..NEW
};
const RETURNED: PodPlacement<'static> = PodPlacement {
    pod_uid: OLD.pod_uid,
    node_uid: "node-3",
    ..NEW
};

fn with_paths(paths: &[PodPlacement<'_>]) -> Store {
    let mut store = Store::new(TRACE);
    store.history = EntityHistory::build(OWNER, paths, 1 << 20).unwrap();
    store
}

impl Store {
    fn segmented<'g>(
        &self,
        auth: ExemplarGrant<'g>,
        request: L1Window,
        budget: TieredExemplarBudget,
    ) -> Result<TieredExemplarSegments<'g>, LinkError> {
        let links = DataLinks::for_pods(OWNER, &self.history, &[TARGET])?;
        links
            .bind_exemplars(TABLET, &self.series, TARGET)?
            .read_tiered_segments(auth, &self.pool, request, self.source(), budget)
    }
}

#[test]
fn committed_references_empty_paths_and_holes_follow_the_same_series() {
    let store = with_paths(&[
        PodPlacement {
            from_ms: 35,
            node_uid: "node-4",
            ..RETURNED
        },
        PodPlacement {
            until_ms: Some(16),
            ..OLD
        },
        REUSED,
        PodPlacement {
            until_ms: Some(35),
            ..RETURNED
        },
        PodPlacement {
            from_ms: 16,
            until_ms: Some(19),
            node_uid: "node-5",
            ..OLD
        },
    ]);
    let auth = store.old();
    let id = auth.series_id;
    let request = window(3, 9, 41);
    assert_eq!(store.read(auth, request, BUDGET), Err(LinkError::Unknown));
    assert_eq!(store.gets(), 0);
    let result = store.segmented(auth, request, BUDGET).unwrap();
    assert_eq!(result.owner, OWNER);
    assert_eq!(result.pod_uid, OLD.pod_uid);
    assert_eq!(result.series_id, id);
    assert_eq!(result.binding, TARGET);
    assert_eq!(result.window, request.range);
    assert_eq!(result.plan.tablet, TABLET);
    assert_eq!(result.plan.watermark, request.watermark);
    assert_eq!(result.manifest_seq, store.pool.lock().manifest_seq());
    assert_eq!(
        result.directory_reset_gen,
        store
            .pool
            .lock()
            .tablet_directory_reset_gen(TABLET)
            .unwrap()
    );
    assert_eq!(
        result.unconfirmed_ranges().collect::<Vec<_>>(),
        [range(9, 10), range(19, 30), range(40, 41)]
    );
    // The empty path intersects a malformed ID at 16 and a pending row
    // at 18. A valid staged row at 19 is in a one-ms hole before reuse.
    let refs = &result.plan.links;
    assert_eq!(refs.len(), 5);
    assert_eq!(
        result.segments().collect::<Vec<_>>(),
        [
            (range(10, 16), &refs[..2]),
            (range(16, 19), &refs[2..2]),
            (range(30, 35), &refs[2..3]),
            (range(35, 40), &refs[3..]),
        ]
    );
    let raw = store.ordinary(request);
    assert_eq!(
        raw.iter().map(|r| r.timestamp_ms).collect::<Vec<_>>(),
        [10, 15, 16, 19, 20, 30, 35, 39]
    );
    for (witness, (ts, seq, trace, covered)) in refs.iter().zip([
        (10, 1, TRACE, range(10, 16)),
        (15, 2, L0_TRACE, range(10, 16)), // L0 wins the exact staging tie
        (30, 1, OTHER, range(30, 35)),
        (35, 2, OTHER, range(35, 40)), // first instant on the new node
        (39, 3, OTHER, range(35, 40)), // sibling has a different trace here
    ]) {
        let row = raw.iter().find(|r| r.timestamp_ms == ts).unwrap();
        assert_eq!(row.labels, exemplar(id, ts, trace).labels);
        assert_eq!(row.origin.tablet_seq, seq);
        assert_eq!(witness.origin, row.origin);
        assert_eq!(witness.trace_id.as_ref(), trace);
        assert_eq!(witness.span_id.as_ref(), SPAN);
        assert_eq!(witness.link.owner, OWNER);
        assert_eq!(witness.link.pod_uid, OLD.pod_uid);
        assert_eq!(witness.link.binding, TARGET);
        assert_eq!(witness.link.window, covered);
        assert_eq!(
            witness.link.confirmed_by,
            MetricPoint {
                series_id: id,
                timestamp_ms: ts
            }
        );
    }
    assert_eq!(store.gets(), 3);
    assert_eq!(store.tier.cache_stats().unwrap().resident_bytes, 0);
    let other = store
        .segmented(grant(id, NEW.pod_uid), request, BUDGET)
        .unwrap();
    assert_eq!(other.plan.links.len(), 1);
    assert_eq!(other.plan.links[0].link.confirmed_by.timestamp_ms, 20);
    assert_eq!(other.plan.links[0].link.window, range(20, 30));
    assert_eq!(other.plan.links[0].origin.tablet_seq, 1);
    assert_eq!(
        other.unconfirmed_ranges().collect::<Vec<_>>(),
        [range(9, 20), range(30, 41)]
    );

    store
        .pool
        .lock()
        .advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq(4))
        .unwrap();
    assert_eq!(
        store.segmented(auth, request, BUDGET),
        Err(LinkError::Unavailable)
    );
    let current = window(4, 9, 41);
    let now = store.segmented(auth, current, BUDGET).unwrap();
    let (covered, visible) = now.segments().nth(1).unwrap();
    assert_eq!(covered, range(16, 19));
    assert_eq!(visible.len(), 1);
    assert_eq!(visible[0].link.confirmed_by.timestamp_ms, 18);
    assert_eq!(visible[0].origin.tablet_seq, 4);

    // The checkpoint-only API still refuses a WAL tail. Once sealed its
    // flat plan agrees, including deduplication and the exact clipped paths.
    let links = DataLinks::for_pods(OWNER, &store.history, &[TARGET]).unwrap();
    let bound = links.bind_exemplars(TABLET, &store.series, TARGET).unwrap();
    assert_eq!(
        bound.read(auth, &store.pool.lock(), current.range, MAX),
        Err(LinkError::Unavailable)
    );
    store.pool.lock().sim_step_checkpoint_l0().unwrap();
    assert_eq!(
        bound
            .read(auth, &store.pool.lock(), current.range, MAX)
            .unwrap(),
        now.plan
    );
}

#[test]
fn clipped_named_series_and_the_last_millisecond_keep_empty_placements() {
    let store = Store::new(TRACE);
    let links = DataLinks::for_pods(OWNER, &store.history, &[TARGET]).unwrap();
    let bound = links
        .bind_exemplars(TABLET, &store.sibling, TARGET)
        .unwrap();
    let auth = grant(store.sibling.series_id, NEW.pod_uid);
    let request = window(3, 39, 41);
    let out = bound
        .read_tiered_segments(auth, &store.pool, request, store.source(), BUDGET)
        .unwrap();
    assert_eq!(out.plan.links.len(), 1);
    assert_eq!(out.plan.links[0].trace_id.as_ref(), TRACE);
    assert_eq!(out.plan.links[0].link.window, range(39, 40));
    assert_eq!(
        out.segments()
            .map(|(r, v)| (r, v.len()))
            .collect::<Vec<_>>(),
        [(range(39, 40), 1), (range(40, 41), 0)]
    );
    assert!(out.unconfirmed_ranges().next().is_none());

    let last = with_paths(&[PodPlacement {
        from_ms: i64::MAX,
        until_ms: None,
        ..OLD
    }]);
    let bounds = TimeRange::inclusive(i64::MAX - 1, i64::MAX).unwrap();
    let out = last
        .segmented(
            ExemplarGrant {
                window: bounds,
                ..last.old()
            },
            L1Window {
                range: bounds,
                ..request
            },
            BUDGET,
        )
        .unwrap();
    assert!(out.plan.links.is_empty());
    assert_eq!(
        out.segments().map(|(r, _)| r).collect::<Vec<_>>(),
        [TimeRange::inclusive(i64::MAX, i64::MAX).unwrap()]
    );
    assert_eq!(
        out.unconfirmed_ranges().collect::<Vec<_>>(),
        [range(i64::MAX - 1, i64::MAX)]
    );
    assert_eq!(last.gets(), 0);
}

#[test]
fn no_get_for_partial_grants_unproved_bindings_or_an_invalid_projection() {
    let store = with_paths(&[OLD, REUSED, RETURNED]);
    let auth = store.old();
    let req = window(3, 10, 40);
    for wrong in [
        ExemplarGrant {
            owner: FOREIGN,
            ..auth
        },
        ExemplarGrant {
            tablet: TabletId(2),
            ..auth
        },
        ExemplarGrant {
            series_id: store.sibling.series_id,
            ..auth
        },
        ExemplarGrant {
            window: range(10, 39),
            ..auth
        },
    ] {
        assert_eq!(
            store.segmented(wrong, req, BUDGET),
            Err(LinkError::Forbidden)
        );
    }
    for wrong in [
        L1Window {
            scope_id: FOREIGN.scope,
            ..req
        },
        L1Window {
            tablet_id: TabletId(2),
            ..req
        },
    ] {
        assert_eq!(
            store.segmented(auth, wrong, BUDGET),
            Err(LinkError::Forbidden)
        );
    }
    assert_eq!(
        store.segmented(auth, window(3, 20, 30), BUDGET),
        Err(LinkError::Unknown)
    );
    assert_eq!(
        store.segmented(grant(auth.series_id, OLD.pod), req, BUDGET),
        Err(LinkError::Unknown)
    );
    for wrong in [window(2, 10, 40), window(4, 10, 40)] {
        assert_eq!(
            store.segmented(auth, wrong, BUDGET),
            Err(LinkError::Unavailable)
        );
    }
    let links = DataLinks::for_pods(OWNER, &store.history, &[TARGET]).unwrap();
    for def in [
        SeriesDef {
            first_origin: OriginSeq::new(Epoch::FIRST, TabletSeq(2), 0),
            ..store.series.clone()
        },
        SeriesDef {
            series_id: auth.series_id,
            ..store.sibling.clone()
        },
        store.sibling.clone(), // explicit k8s_pod_uid excludes OLD
    ] {
        let bound = links.bind_exemplars(TABLET, &def, TARGET).unwrap();
        let wrong = grant(def.series_id, OLD.pod_uid);
        assert_eq!(
            bound.read_tiered_segments(wrong, &store.pool, req, store.source(), BUDGET),
            Err(LinkError::Unknown)
        );
    }
    let bound = links.bind_exemplars(TABLET, &store.series, TARGET).unwrap();
    let cached = ColdTier::start_with_cache_stats(
        DirectoryObjects::open(store.objects.path()).unwrap(),
        BUDGET.limits.max_part_bytes,
        BUDGET.limits.max_part_bytes,
    )
    .unwrap();
    for source in [
        ColdWindowSource {
            tier: &cached,
            ..store.source()
        },
        ColdWindowSource {
            local_root: store.root.path(),
            ..store.source()
        },
    ] {
        assert_eq!(
            bound.read_tiered_segments(auth, &store.pool, req, source, BUDGET),
            Err(LinkError::InvalidInput)
        );
    }
    fs::create_dir(store.projection.path().join("not-empty")).unwrap();
    assert_eq!(
        store.segmented(auth, req, BUDGET),
        Err(LinkError::InvalidInput)
    );
    assert_eq!(store.gets(), 0);
    assert_eq!(cached.cache_stats().unwrap().object_gets, 0);
}

#[test]
fn a_conflict_in_the_later_path_rejects_the_whole_cut_only_when_committed() {
    let store = with_paths(&[REUSED, RETURNED, OLD]);
    let auth = store.old();
    let id = auth.series_id;
    // Equal target, different value. The native reader keeps both, while
    // link deduplication retains the first original in native order.
    let mut duplicate = exemplar(id, 30, OTHER);
    duplicate.value = 3.0;
    let trace = "ABCDEF0123456789ABCDEF0123456789";
    let span = "FEDCBA9876543210";
    let mut staged = exemplar(id, 36, trace);
    staged.labels[0] = label("span_id", span);
    write(
        &mut store.pool.lock(),
        vec![],
        &[],
        vec![duplicate, exemplar(id, 20, TRACE), staged], // conflict only for REUSED
        true,
    );
    let mut conflict = exemplar(id, 30, OTHER);
    conflict.labels[0] = label("span_id", "fedcba9876543210");
    write(&mut store.pool.lock(), vec![], &[], vec![conflict], false);
    let request = window(5, 10, 40);
    let result = store.segmented(auth, request, BUDGET).unwrap();
    let (_, later) = result.segments().nth(1).unwrap();
    assert_eq!(later.len(), 4);
    assert_eq!(later[0].link.confirmed_by.timestamp_ms, 30);
    assert_eq!(later[0].origin.tablet_seq, 1);
    assert_eq!(later[0].span_id.as_ref(), SPAN);
    assert_eq!(later[2].link.confirmed_by.timestamp_ms, 36);
    assert_eq!(later[2].origin.tablet_seq, 5);
    assert_eq!(later[2].trace_id.as_ref(), trace);
    assert_eq!(later[2].span_id.as_ref(), span);
    assert_eq!(
        store.segmented(grant(id, NEW.pod_uid), request, BUDGET),
        Err(LinkError::Unknown)
    );
    store
        .pool
        .lock()
        .advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq(6))
        .unwrap();
    let before = store.gets();
    assert_eq!(
        store.segmented(auth, window(6, 10, 40), BUDGET),
        Err(LinkError::Unknown)
    );
    assert_eq!(store.gets(), before + 2);
}

#[test]
fn the_index_is_built_once_and_scans_objects_and_output_are_charged_for_both_reads() {
    let store = with_paths(&[REUSED, OLD, RETURNED]);
    let request = window(3, 10, 40);
    let auth = store.old();
    let read = |budget| store.segmented(auth, request, budget);
    let mut exact = BUDGET;
    exact.index.max_catalog_parts = 1;
    // Each native read pays for three passes over two catalog entries, one
    // exemplar header, two candidates, 4 L1 + 3 L0 + 5 staged rows and a GET.
    exact.query.max_examined_parts = 14;
    exact.query.max_candidates = 4;
    exact.limits.max_parts = 4;
    exact.limits.max_backfill_bytes = 2 * store.receipts.values().next().unwrap().bytes();
    exact.limits.max_selected_rows = 24;
    exact.links.max_scanned = 24;
    exact.links.max_links = 6;
    let identity = OWNER.namespace.len() + OWNER.cluster.unwrap().len() + OLD.pod_uid.len();
    exact.links.max_output_bytes = size_of::<TieredExemplarSegments<'_>>()
        + identity
        + 2 * size_of::<TimeRange>()
        + 6 * (size_of::<ExemplarLink<'_>>() + identity + TRACE.len() + SPAN.len());
    assert_eq!(read(exact).unwrap().plan.links.len(), 6);
    assert_eq!(store.gets(), 2);
    assert_eq!(
        store.tier.cache_stats().unwrap().fetched_bytes,
        exact.limits.max_backfill_bytes as u64
    );

    let mut short = exact;
    short.index.max_index_bytes = 1;
    assert_eq!(read(short), Err(LinkError::Budget));
    short = exact;
    short.links.timeout = Duration::ZERO;
    assert_eq!(read(short), Err(LinkError::Budget));
    short = exact;
    short.links.max_scanned -= 1;
    assert_eq!(read(short), Err(LinkError::Budget));
    short = exact;
    short.query.max_candidates -= 1;
    assert_eq!(read(short), Err(LinkError::Budget));
    short = exact;
    short.query.max_examined_parts -= 1;
    assert_eq!(read(short), Err(LinkError::Budget));
    for limits in [
        WindowLimits {
            max_parts: 3,
            ..exact.limits
        },
        WindowLimits {
            max_selected_rows: 23,
            ..exact.limits
        },
        WindowLimits {
            max_payload_bytes: 1,
            ..exact.limits
        },
        WindowLimits {
            max_backfill_bytes: exact.limits.max_backfill_bytes - 1,
            ..exact.limits
        },
    ] {
        assert!(read(TieredExemplarBudget { limits, ..exact }).is_err());
    }
    assert_eq!(store.gets(), 2);
    // Each segment alone fits all these output limits.
    short = exact;
    short.links.max_links -= 1;
    assert_eq!(read(short), Err(LinkError::Budget));
    short = exact;
    short.links.max_output_bytes -= 1;
    assert_eq!(read(short), Err(LinkError::Budget));
    let restricted = traces(7, false, 5);
    let links = DataLinks::for_pods(OWNER, &store.history, &[restricted]).unwrap();
    let bound = links
        .bind_exemplars(TABLET, &store.series, restricted)
        .unwrap();
    assert_eq!(
        bound.read_tiered_segments(auth, &store.pool, request, store.source(), exact),
        Err(LinkError::Budget)
    );
    assert_eq!(store.gets(), 8);
}

#[test]
fn empty_placements_are_bounded_before_the_first_object_read() {
    let paths: Vec<_> = (0..1025)
        .map(|start| PodPlacement {
            from_ms: start,
            until_ms: Some(start + 1),
            ..OLD
        })
        .collect();
    let store = with_paths(&paths);
    let request = window(3, 0, 1025);
    let auth = ExemplarGrant {
        window: request.range,
        ..store.old()
    };
    let mut budget = BUDGET;
    budget.query.max_examined_parts = 8 * 1025;
    budget.query.max_candidates = 2 * 1025;
    budget.limits.max_parts = 2 * 1025;
    budget.limits.max_selected_rows = 12 * 1025;
    budget.limits.max_payload_bytes *= 1025;
    budget.limits.max_backfill_bytes *= 1025;
    assert_eq!(
        store.segmented(auth, request, budget),
        Err(LinkError::Budget)
    );
    assert_eq!(store.gets(), 0);
}

#[derive(Clone, Copy)]
enum Change<'a> {
    Swap(&'a Store, usize),
    WrongObject(&'a Store),
    Commit,
    Compact,
    Fence,
}

struct Interleave<'a> {
    store: &'a Store,
    after_gets: u64,
    locks: Cell<usize>,
    change: Change<'a>,
}

impl SharedPoolLock<RealFs, SimClock> for Interleave<'_> {
    type Guard<'a>
        = MutexGuard<'a, Pool>
    where
        Self: 'a;

    fn lock_exclusive(&self) -> Self::Guard<'_> {
        self.try_lock_exclusive().expect("nested pool lock")
    }

    fn try_lock_exclusive(&self) -> Option<Self::Guard<'_>> {
        if self.store.gets() != self.after_gets {
            return self.store.pool.try_lock();
        }
        let n = self.locks.get() + 1;
        self.locks.set(n);
        // At zero GETs, selection precedes the first pin. After a GET the
        // first acquisition is the native reader's own revalidation.
        let at = match self.change {
            Change::Swap(_, at) => at,
            _ => 2,
        };
        if n != at {
            return self.store.pool.try_lock();
        }
        match self.change {
            Change::Swap(other, _) => other.pool.try_lock(),
            Change::WrongObject(other) => {
                let (&key, receipt) = self.store.receipts.first_key_value().unwrap();
                let wrong = &other.receipts[&key];
                assert_ne!(receipt, wrong);
                fs::copy(
                    other.objects.path().join(wrong.object_name()),
                    self.store.objects.path().join(receipt.object_name()),
                )
                .unwrap();
                self.store.pool.try_lock()
            }
            Change::Commit => {
                let mut guard = self.store.pool.try_lock()?;
                guard
                    .advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq(4))
                    .unwrap();
                Some(guard)
            }
            Change::Compact => {
                let mut guard = self.store.pool.try_lock()?;
                let id = guard.l0_part_ids(TABLET).unwrap()[0];
                guard.sim_step_compact_l0_to_l1(id).unwrap();
                Some(guard)
            }
            Change::Fence => {
                let mut guard = self.store.pool.try_lock()?;
                guard.fence_tablet(TABLET, Epoch(2)).unwrap();
                Some(guard)
            }
        }
    }
}

#[test]
fn no_spliced_snapshot_or_prefix_on_late_failure_even_after_native_revalidation() {
    let identical = Store::new(TRACE);
    let other = Store::new(OTHER);
    for (after_gets, change, attempts) in [
        (0, Change::Swap(&identical, 2), 0),
        (1, Change::Swap(&identical, 2), 1),
        (1, Change::Commit, 1),
        (1, Change::WrongObject(&other), 2),
        (2, Change::Swap(&identical, 2), 2),
        (2, Change::Compact, 2),
        (2, Change::Fence, 2),
    ] {
        let store = with_paths(&[OLD, RETURNED]);
        assert_eq!(store.series, identical.series);
        let pool = Interleave {
            store: &store,
            after_gets,
            change,
            locks: Cell::new(0),
        };
        let links = DataLinks::for_pods(OWNER, &store.history, &[TARGET]).unwrap();
        let bound = links.bind_exemplars(TABLET, &store.series, TARGET).unwrap();
        assert_eq!(
            bound.read_tiered_segments(
                store.old(),
                &pool,
                window(3, 10, 40),
                store.source(),
                BUDGET
            ),
            Err(LinkError::Unavailable)
        );
        assert!(pool.locks.get() >= 2);
        assert_eq!(store.gets(), attempts);
        if matches!(change, Change::WrongObject(_)) {
            // The archive was valid for the first interval. The retained
            // originals still work and must never mask a failed second GET.
            assert!(!store.ordinary(window(3, 30, 40)).is_empty());
        }
    }
}
