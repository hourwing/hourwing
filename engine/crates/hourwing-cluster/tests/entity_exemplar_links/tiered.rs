// SPDX-License-Identifier: Apache-2.0
//! The ordinary view reads retained originals. Only the tiered path can
//! observe GET failures in the separate local object directory.

#[path = "tiered/batch.rs"]
mod batch;
#[path = "tiered/segments.rs"]
mod segments;

use super::*;
use hourwing_cluster::entity_links::exemplars::tiered::TieredExemplarBudget;
use hourwing_tablet_contract::TimedExemplar;
use hourwing_tablet_store::{
    l1_part::{
        cold::{ArchivedPart, ColdTier, DirectoryObjects},
        tiered_read::{L1Window, WindowLimits},
    },
    l1_part_filename,
    store_pool::cold_index::{window::ColdWindowSource, ColdIndexBudget, ColdQueryBudget},
    SharedPoolLock,
};
use parking_lot::{Mutex, MutexGuard};
use std::fs;
use tempfile::{tempdir, TempDir};

const L0_TRACE: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const STAGED_TRACE: &str = "cccccccccccccccccccccccccccccccc";
const BUDGET: TieredExemplarBudget = TieredExemplarBudget {
    links: MAX,
    index: ColdIndexBudget {
        max_catalog_parts: 8,
        max_index_bytes: 1 << 16,
    },
    query: ColdQueryBudget {
        max_examined_parts: 32,
        max_index_blocks: 16,
        max_candidates: 8,
    },
    limits: WindowLimits {
        max_parts: 8,
        max_part_bytes: 1 << 20,
        max_backfill_bytes: 1 << 20,
        max_selected_rows: 64,
        max_payload_bytes: 1 << 20,
        max_series_quota: 2,
    },
};

fn window(seq: u64, start: i64, end: i64) -> L1Window {
    L1Window {
        tablet_id: TABLET,
        scope_id: OWNER.scope,
        range: range(start, end),
        watermark: ReadWatermark::new(Epoch::FIRST, TabletSeq(seq)),
    }
}

struct Store {
    pool: Mutex<Pool>,
    series: SeriesDef,
    sibling: SeriesDef,
    history: EntityHistory,
    tier: ColdTier<DirectoryObjects>,
    receipts: BTreeMap<u64, ArchivedPart>,
    root: TempDir,
    objects: TempDir,
    projection: TempDir,
}

impl Store {
    fn new(cold_trace: &str) -> Self {
        let root = tempdir().unwrap();
        let mut pool = Pool::open_product(
            RealFs::default(),
            root.path(),
            Arc::new(SimClock::new(1)),
            TabletPoolConfig::default(),
        )
        .unwrap();
        pool.enable_catalog_v2();
        let slots = SlotRange::new(0, 127).unwrap();
        let group = ScopeGroupId::SHARED;
        pool.register_tablet(TabletRegistration::standard(
            group,
            TABLET,
            slots,
            Epoch::FIRST,
            TabletRole::Primary,
            CoverageManifest::new_full(group, TABLET, slots, Epoch::FIRST),
        ))
        .unwrap();

        // No scrape points. Both generations reuse one endpoint-only series.
        let def = define(&mut pool, OWNER.scope, &[("pod", "")]);
        let sibling = define(&mut pool, OWNER.scope, &[("k8s_pod_uid", NEW.pod_uid)]);
        let (id, alias) = (def.series_id, sibling.series_id);
        write(
            &mut pool,
            vec![def, sibling],
            &[],
            vec![
                exemplar(id, 10, cold_trace),
                exemplar(id, 20, OTHER), // deletion gap
                exemplar(id, 30, OTHER),
                exemplar(alias, 10, OTHER),
            ],
            true,
        );
        let first = pool.sim_step_checkpoint_l0().unwrap();
        pool.sim_step_compact_l0_to_l1(first[0].part_id).unwrap();
        let parts = pool.l1_parts(TABLET).unwrap();
        assert_eq!(parts.len(), 1);
        let part = parts.into_iter().next().unwrap();
        assert_eq!((part.sample_count, part.exemplar_count), (0, 4));

        let objects = tempdir().unwrap();
        let directory = DirectoryObjects::open(objects.path()).unwrap();
        let limit = BUDGET.limits.max_part_bytes;
        let publisher = ColdTier::start(directory.clone(), limit, 0).unwrap();
        let key = part.part_id;
        let receipt = publisher
            .try_archive(root.path(), part)
            .unwrap()
            .recv_timeout(Duration::from_secs(10))
            .unwrap()
            .unwrap();
        drop(publisher);

        write(
            &mut pool,
            vec![],
            &[],
            vec![
                exemplar(id, 15, L0_TRACE),
                exemplar(id, 16, "malformed"),
                exemplar(id, 35, OTHER),
            ],
            true,
        );
        let checkpoint = pool.sim_step_checkpoint_l0().unwrap();
        assert_eq!(
            checkpoint[0]
                .section_for_scope(OWNER.scope)
                .unwrap()
                .exemplar_count,
            3
        );
        write(
            &mut pool,
            vec![],
            &[],
            vec![
                exemplar(id, 15, L0_TRACE), // duplicate from L0
                exemplar(id, 19, STAGED_TRACE),
                exemplar(id, 39, OTHER),
                exemplar(alias, 39, TRACE),
            ],
            true,
        );
        write(&mut pool, vec![], &[], vec![exemplar(id, 18, OTHER)], false);
        let fence = pool.tablet_fence_state(TABLET).unwrap();
        assert_eq!(
            (
                fence.checkpoint_cut_seq,
                fence.committed_seq,
                fence.durable_seq
            ),
            (TabletSeq(2), TabletSeq(3), TabletSeq(4))
        );
        Self {
            series: durable(&pool, id),
            sibling: durable(&pool, alias),
            pool: Mutex::new(pool),
            history: history(),
            tier: ColdTier::start_with_cache_stats(directory, limit, 0).unwrap(),
            receipts: BTreeMap::from([(key, receipt)]),
            root,
            objects,
            projection: tempdir().unwrap(),
        }
    }

    fn source(&self) -> ColdWindowSource<'_, DirectoryObjects> {
        ColdWindowSource {
            local_root: self.projection.path(),
            tier: &self.tier,
            receipts: &self.receipts,
        }
    }

    fn gets(&self) -> u64 {
        self.tier.cache_stats().unwrap().object_gets
    }

    fn old(&self) -> ExemplarGrant<'static> {
        grant(self.series.series_id, OLD.pod_uid)
    }

    fn read<'g>(
        &self,
        auth: ExemplarGrant<'g>,
        request: L1Window,
        budget: TieredExemplarBudget,
    ) -> Result<ExemplarPlan<'g>, LinkError> {
        let links = DataLinks::for_pods(OWNER, &self.history, &[TARGET])?;
        links
            .bind_exemplars(TABLET, &self.series, TARGET)?
            .read_tiered(auth, &self.pool, request, self.source(), budget)
    }

    fn ordinary(&self, request: L1Window) -> Vec<TimedExemplar> {
        self.ordinary_for(&self.series, request)
    }

    fn ordinary_for(&self, registered: &SeriesDef, request: L1Window) -> Vec<TimedExemplar> {
        let view = self
            .pool
            .lock()
            .open_exemplar_read_view(TABLET, OWNER.scope, request.watermark, request.range)
            .unwrap();
        let mut rows = Vec::new();
        view.visit_exemplars(
            Some(&[registered.series_id]),
            |_| true,
            |e| e,
            |def, points| {
                assert_eq!(def, registered);
                assert!(rows.is_empty());
                rows = points;
                Ok(())
            },
        )
        .unwrap();
        rows
    }
}

#[test]
fn committed_staging_l0_and_archived_l1_match_each_origin_at_the_reused_endpoint() {
    let store = Store::new(TRACE);
    let id = store.series.series_id;
    let old = store.old();
    let request = window(3, 10, 20);
    let links = DataLinks::for_pods(OWNER, &store.history, &[TARGET]).unwrap();
    let bound = links.bind_exemplars(TABLET, &store.series, TARGET).unwrap();
    assert_eq!(
        bound.read(old, &store.pool.lock(), request.range, MAX),
        Err(LinkError::Unavailable)
    );

    let check = |auth: ExemplarGrant<'_>, req: L1Window, ledger: &[(i64, u64, &str)]| {
        let mut ordinary = store.ordinary(req);
        // The raw reader also returns the intentionally malformed trace ID.
        if auth.pod_uid == OLD.pod_uid {
            let malformed = ordinary
                .iter()
                .position(|row| row.timestamp_ms == 16)
                .unwrap();
            let row = ordinary.remove(malformed);
            assert_eq!(row.labels, exemplar(id, 16, "malformed").labels);
            assert_eq!(row.origin.tablet_seq, 2);
        }
        let before = store.gets();
        let plan = store.read(auth, req, BUDGET).unwrap();
        assert_eq!(store.gets(), before + 1);
        assert_eq!((plan.tablet, plan.watermark), (TABLET, req.watermark));
        assert_eq!(ordinary.len(), ledger.len());
        assert_eq!(plan.links.len(), ledger.len());
        for ((row, reference), &(ts, seq, trace)) in ordinary.iter().zip(&plan.links).zip(ledger) {
            assert_eq!((row.series_id, row.timestamp_ms), (id, ts));
            assert_eq!(row.labels, exemplar(id, ts, trace).labels);
            assert_eq!(row.origin.tablet_seq, seq);
            assert_eq!(reference.origin, row.origin);
            assert_eq!(reference.trace_id.as_ref(), trace);
            assert_eq!(reference.span_id.as_ref(), SPAN);
            assert_eq!(reference.link.owner, OWNER);
            assert_eq!(reference.link.pod_uid, auth.pod_uid);
            assert_eq!(reference.link.binding, TARGET);
            assert_eq!(reference.link.window, req.range);
            assert_eq!(
                reference.link.confirmed_by,
                MetricPoint {
                    series_id: id,
                    timestamp_ms: ts
                }
            );
        }
    };
    check(
        old,
        request,
        &[(10, 1, TRACE), (15, 2, L0_TRACE), (19, 3, STAGED_TRACE)],
    );
    check(
        grant(id, NEW.pod_uid),
        window(3, 30, 40),
        &[(30, 1, OTHER), (35, 2, OTHER), (39, 3, OTHER)],
    );
    let (&key, receipt) = store.receipts.first_key_value().unwrap();
    let stats = store.tier.cache_stats().unwrap();
    assert_eq!(stats.fetched_bytes, 2 * receipt.bytes() as u64);
    assert_eq!(stats.resident_bytes, 0);
    assert!(store.root.path().join(l1_part_filename(key)).is_file());
    assert!(!store.projection.path().join(l1_part_filename(key)).exists());

    // Advancing the cut is sufficient. No query may checkpoint on our behalf.
    store
        .pool
        .lock()
        .advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq(4))
        .unwrap();
    assert_eq!(
        store.read(old, request, BUDGET),
        Err(LinkError::Unavailable)
    );
    assert_eq!(store.gets(), 2);
    let current = window(4, 10, 20);
    check(
        old,
        current,
        &[
            (10, 1, TRACE),
            (15, 2, L0_TRACE),
            (18, 4, OTHER),
            (19, 3, STAGED_TRACE),
        ],
    );
    assert_eq!(
        store
            .pool
            .lock()
            .tablet_fence_state(TABLET)
            .unwrap()
            .checkpoint_cut_seq,
        TabletSeq(2)
    );
    store.pool.lock().sim_step_checkpoint_l0().unwrap();
    let sealed = bound
        .read(old, &store.pool.lock(), current.range, MAX)
        .unwrap();
    assert_eq!(store.read(old, current, BUDGET).unwrap(), sealed);
}

#[test]
fn a_single_millisecond_distinguishes_named_and_endpoint_only_series() {
    let store = Store::new(TRACE);
    let request = window(3, 39, 40);
    let links = DataLinks::for_pods(OWNER, &store.history, &[TARGET]).unwrap();
    for (def, trace) in [(&store.series, OTHER), (&store.sibling, TRACE)] {
        let bound = links.bind_exemplars(TABLET, def, TARGET).unwrap();
        let auth = grant(def.series_id, NEW.pod_uid);
        let plan = bound
            .read_tiered(auth, &store.pool, request, store.source(), BUDGET)
            .unwrap();
        assert_eq!(plan.links.len(), 1);
        let witness = &plan.links[0];
        assert_eq!(witness.link.confirmed_by.series_id, def.series_id);
        assert_eq!(witness.link.confirmed_by.timestamp_ms, 39);
        assert_eq!(witness.link.window, request.range);
        assert_eq!(witness.origin.tablet_seq, 3);
        assert_eq!(witness.trace_id.as_ref(), trace);
    }
    assert!(store
        .read(store.old(), window(3, 16, 17), BUDGET)
        .unwrap()
        .links
        .is_empty());
}

#[test]
fn route_cut_full_registration_and_one_complete_placement_precede_get() {
    let store = Store::new(TRACE);
    let old = store.old();
    let request = window(3, 10, 20);
    for auth in [
        ExemplarGrant {
            owner: FOREIGN,
            ..old
        },
        ExemplarGrant {
            tablet: TabletId(2),
            ..old
        },
        ExemplarGrant {
            series_id: store.sibling.series_id,
            ..old
        },
        ExemplarGrant {
            window: range(11, 20),
            ..old
        },
    ] {
        assert_eq!(store.read(auth, request, BUDGET), Err(LinkError::Forbidden));
    }
    for wrong in [
        L1Window {
            scope_id: FOREIGN.scope,
            ..request
        },
        L1Window {
            tablet_id: TabletId(2),
            ..request
        },
    ] {
        assert_eq!(store.read(old, wrong, BUDGET), Err(LinkError::Forbidden));
    }
    for wrong in [
        window(2, 10, 20),
        window(4, 10, 20),
        L1Window {
            watermark: ReadWatermark::new(Epoch(2), TabletSeq(3)),
            ..request
        },
    ] {
        assert_eq!(store.read(old, wrong, BUDGET), Err(LinkError::Unavailable));
    }
    let new = grant(old.series_id, NEW.pod_uid);
    for (auth, wrong) in [
        (new, request),
        (old, window(3, 20, 30)),
        (old, window(3, 30, 40)),
        (old, window(3, 10, 40)),
        (new, window(3, 39, 41)), // one UID, two placements
        (grant(old.series_id, OLD.pod), request),
    ] {
        assert_eq!(store.read(auth, wrong, BUDGET), Err(LinkError::Unknown));
    }

    let links = DataLinks::for_pods(OWNER, &store.history, &[TARGET]).unwrap();
    assert!(matches!(
        DataLinks::default().bind_exemplars(TABLET, &store.series, TARGET),
        Err(LinkError::Disabled)
    ));
    assert!(matches!(
        links.bind_exemplars(TABLET, &store.series, traces(8, false, 20)),
        Err(LinkError::Unbound)
    ));
    for def in [
        SeriesDef {
            series_id: old.series_id,
            ..store.sibling.clone()
        },
        SeriesDef {
            first_origin: OriginSeq::new(Epoch::FIRST, TabletSeq(2), 0),
            ..store.series.clone()
        },
        store.sibling.clone(), // explicit k8s_pod_uid only matches NEW
    ] {
        let bound = links.bind_exemplars(TABLET, &def, TARGET).unwrap();
        let auth = grant(def.series_id, OLD.pod_uid);
        assert_eq!(
            bound.read_tiered(auth, &store.pool, request, store.source(), BUDGET),
            Err(LinkError::Unknown)
        );
    }
    store.pool.lock().fence_tablet(TABLET, Epoch(2)).unwrap();
    assert_eq!(
        store.read(old, request, BUDGET),
        Err(LinkError::Unavailable)
    );
    assert_eq!(store.gets(), 0);
}

#[test]
fn fresh_get_is_required_even_with_an_intact_original_or_a_matching_part_id() {
    let store = Store::new(TRACE);
    let other = Store::new(OTHER);
    let old = store.old();
    let request = window(3, 10, 20);
    let links = DataLinks::for_pods(OWNER, &store.history, &[TARGET]).unwrap();
    let bound = links.bind_exemplars(TABLET, &store.series, TARGET).unwrap();
    let read = |source: ColdWindowSource<'_, DirectoryObjects>| {
        bound.read_tiered(old, &store.pool, request, source, BUDGET)
    };
    let (&key, receipt) = store.receipts.first_key_value().unwrap();
    let wrong = &other.receipts[&key];
    assert_eq!(store.series, other.series);
    assert_ne!(receipt, wrong);
    assert!(read(other.source()).is_err());
    assert_eq!(other.gets(), 0);
    let missing = BTreeMap::new();
    assert!(read(ColdWindowSource {
        receipts: &missing,
        ..store.source()
    })
    .is_err());
    let cached = ColdTier::start_with_cache_stats(
        DirectoryObjects::open(store.objects.path()).unwrap(),
        BUDGET.limits.max_part_bytes,
        BUDGET.limits.max_part_bytes,
    )
    .unwrap();
    assert_eq!(
        read(ColdWindowSource {
            tier: &cached,
            ..store.source()
        }),
        Err(LinkError::InvalidInput)
    );
    let filename = l1_part_filename(key);
    let copy = store.projection.path().join(&filename);
    fs::copy(store.root.path().join(&filename), &copy).unwrap();
    assert!(read(store.source()).is_err());
    fs::remove_file(copy).unwrap();
    assert_eq!(store.gets(), 0);
    assert_eq!(read(store.source()).unwrap().links.len(), 3);
    assert_eq!(store.gets(), 1);

    let object = store.objects.path().join(receipt.object_name());
    fs::copy(other.objects.path().join(wrong.object_name()), &object).unwrap();
    assert!(read(store.source()).is_err());
    assert_eq!(store.gets(), 2);
    fs::remove_file(object).unwrap();
    assert!(read(store.source()).is_err());
    assert_eq!(store.gets(), 3);
    assert!(!store.ordinary(request).is_empty());
}

#[test]
fn no_prefix_on_cross_layer_conflict_or_insufficient_total_budget() {
    let store = Store::new(TRACE);
    let auth = store.old();
    let request = window(3, 10, 20);
    let read = |budget| store.read(auth, request, budget);
    let bytes = size_of::<ExemplarPlan<'_>>()
        + 3 * (size_of::<ExemplarLink<'_>>()
            + OWNER.namespace.len()
            + OWNER.cluster.unwrap().len()
            + OLD.pod_uid.len()
            + TRACE.len()
            + SPAN.len());
    let mut exact = BUDGET;
    exact.links.max_output_bytes = bytes;
    exact.links.max_links = 3;
    // Charge 4 L1 + 3 L0 + 5 staging, including another ID, an invalid
    // trace, another UID, a duplicate, a deletion gap and the pending tail.
    exact.links.max_scanned = 12;
    exact.limits.max_selected_rows = 12;
    exact.limits.max_backfill_bytes = store.receipts.values().map(ArchivedPart::bytes).sum();
    assert_eq!(read(exact).unwrap().links.len(), 3);
    for links in [
        ExemplarBudget {
            max_scanned: 11,
            ..exact.links
        },
        ExemplarBudget {
            timeout: Duration::ZERO,
            ..exact.links
        },
    ] {
        assert!(read(TieredExemplarBudget { links, ..exact }).is_err());
    }
    for limits in [
        WindowLimits {
            max_selected_rows: 11,
            ..exact.limits
        },
        WindowLimits {
            max_backfill_bytes: exact.limits.max_backfill_bytes - 1,
            ..exact.limits
        },
        WindowLimits {
            max_payload_bytes: 1,
            ..exact.limits
        },
        WindowLimits {
            max_parts: 1,
            ..exact.limits
        },
    ] {
        assert!(read(TieredExemplarBudget { limits, ..exact }).is_err());
    }
    let mut short = exact;
    short.query.max_candidates = 1;
    assert_eq!(read(short), Err(LinkError::Budget));
    assert_eq!(store.gets(), 1);
    for links in [
        ExemplarBudget {
            max_links: 2,
            ..exact.links
        },
        ExemplarBudget {
            max_output_bytes: bytes - 1,
            ..exact.links
        },
    ] {
        assert_eq!(
            read(TieredExemplarBudget { links, ..exact }),
            Err(LinkError::Budget)
        );
    }

    // Pending conflict at the same instant as the archived exemplar.
    write(
        &mut store.pool.lock(),
        vec![],
        &[],
        vec![exemplar(auth.series_id, 10, OTHER)],
        false,
    );
    assert_eq!(read(BUDGET).unwrap().links.len(), 3);
    store
        .pool
        .lock()
        .advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq(5))
        .unwrap();
    assert_eq!(
        store.read(auth, window(5, 10, 20), BUDGET),
        Err(LinkError::Unknown)
    );
}

#[test]
fn a_change_after_the_native_recheck_invalidates_the_entire_plan() {
    use std::cell::Cell;

    // The first reacquisition after GET is the native reader's own check.
    // Change the pool on the following acquisition, after that check passed.
    #[derive(Clone, Copy)]
    enum Change<'a> {
        Swap(&'a Store),
        Compact,
        Commit,
    }

    struct LateChange<'a> {
        store: &'a Store,
        change: Change<'a>,
        post_get_locks: Cell<usize>,
    }

    impl SharedPoolLock<RealFs, SimClock> for LateChange<'_> {
        type Guard<'a>
            = MutexGuard<'a, Pool>
        where
            Self: 'a;

        fn lock_exclusive(&self) -> Self::Guard<'_> {
            self.try_lock_exclusive()
                .expect("unexpected nested pool lock")
        }

        fn try_lock_exclusive(&self) -> Option<Self::Guard<'_>> {
            let mut guard = self.store.pool.try_lock()?;
            if self.store.gets() != 0 {
                let locks = self.post_get_locks.get() + 1;
                self.post_get_locks.set(locks);
                if locks == 2 {
                    match self.change {
                        Change::Swap(other) => return other.pool.try_lock(),
                        Change::Compact => {
                            let id = guard.l0_part_ids(TABLET).unwrap()[0];
                            guard.sim_step_compact_l0_to_l1(id).unwrap();
                        }
                        Change::Commit => {
                            guard
                                .advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq(4))
                                .unwrap();
                        }
                    }
                }
            }
            Some(guard)
        }
    }

    let other = Store::new(OTHER);
    for change in [Change::Swap(&other), Change::Compact, Change::Commit] {
        let store = Store::new(TRACE);
        assert_eq!(store.series, other.series);
        let pool = LateChange {
            store: &store,
            change,
            post_get_locks: Cell::new(0),
        };
        let links = DataLinks::for_pods(OWNER, &store.history, &[TARGET]).unwrap();
        let bound = links.bind_exemplars(TABLET, &store.series, TARGET).unwrap();
        let result = bound.read_tiered(
            store.old(),
            &pool,
            window(3, 10, 20),
            store.source(),
            BUDGET,
        );
        assert_eq!(result, Err(LinkError::Unavailable));
        assert_eq!(store.gets(), 1);
        assert!(pool.post_get_locks.get() >= 2);
        let committed = if matches!(change, Change::Commit) {
            4
        } else {
            3
        };
        assert_eq!(
            store
                .pool
                .lock()
                .tablet_fence_state(TABLET)
                .unwrap()
                .committed_seq,
            TabletSeq(committed)
        );
    }
}
