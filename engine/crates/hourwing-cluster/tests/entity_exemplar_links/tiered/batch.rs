// SPDX-License-Identifier: Apache-2.0
//! Shared real archives, retained originals, L0 and a pending staging tail.

#[path = "batch/combined.rs"]
mod combined;

use super::*;
use hourwing_cluster::entity_links::exemplars::{
    tiered::batch::TieredExemplarBatch, ExemplarLinks,
};
use std::cell::Cell;
use std::ops::Range;

const PAIR: &str = "AbCdEf0123456789AbCdEf0123456789";
const MIXED_SPAN: &str = "aBCDef0123456789";

fn shared(id: SeriesId) -> WriteExemplar {
    let mut row = exemplar(id, 37, PAIR);
    row.labels[0] = label("span_id", MIXED_SPAN);
    row
}

fn archive_pair(store: &mut Store, samples: &[(SeriesId, i64)]) -> SeriesId {
    let a = store.series.series_id;
    let mut pool = store.pool.lock();
    let metric = define(
        &mut pool,
        OWNER.scope,
        &[
            ("__name__", "http_request_duration_seconds"),
            ("pod_uid", NEW.pod_uid),
        ],
    );
    let b = metric.series_id;
    // Seal the old staging tail and both new witnesses in a second L1.
    // The first L1 and the old L0 stay installed.
    write(
        &mut pool,
        vec![metric],
        samples,
        vec![shared(a), shared(b)],
        true,
    );
    let checkpoint = pool.sim_step_checkpoint_l0().unwrap();
    let parts = pool
        .sim_step_compact_l0_to_l1(checkpoint[0].part_id)
        .unwrap();
    assert_eq!(parts.len(), 1);
    let part = parts.into_iter().next().unwrap();
    assert_eq!(
        (part.sample_count, part.exemplar_count),
        (samples.len() as u64, 7)
    );
    let id = part.part_id;
    let receipt = store
        .tier
        .try_archive(store.root.path(), part)
        .unwrap()
        .recv_timeout(Duration::from_secs(10))
        .unwrap()
        .unwrap();
    assert!(store.receipts.insert(id, receipt).is_none());
    b
}

fn fixture() -> (Store, SeriesDef) {
    let mut store = Store::new(TRACE);
    let a = store.series.series_id;
    let b = archive_pair(&mut store, &[]);
    let mut pool = store.pool.lock();

    // Both a native duplicate and a distinct value confirming the same
    // reference. The latter reaches ExemplarPlan::record as a second row.
    write(
        &mut pool,
        vec![],
        &[],
        vec![
            shared(a),
            WriteExemplar {
                value: 2.0,
                ..shared(a)
            },
            exemplar(b, 36, "bad"),
            exemplar(b, 38, STAGED_TRACE),
        ],
        true,
    );
    write(&mut pool, vec![], &[], vec![exemplar(b, 37, OTHER)], false);
    let metric = durable(&pool, b);
    drop(pool);
    assert_eq!(store.gets(), 0);
    (store, metric)
}

fn auth(def: &SeriesDef) -> ExemplarGrant<'static> {
    grant(def.series_id, NEW.pod_uid)
}

fn batch(
    store: &Store,
    metric: &SeriesDef,
    budget: TieredExemplarBudget,
) -> Result<TieredExemplarBatch<'static>, LinkError> {
    let links = DataLinks::for_pods(OWNER, &store.history, &[TARGET])?;
    let a = links.bind_exemplars(TABLET, &store.series, TARGET)?;
    let b = links.bind_exemplars(TABLET, metric, TARGET)?;
    let empty = links.bind_exemplars(TABLET, &store.sibling, TARGET)?;
    ExemplarLinks::read_tiered_batch(
        &[
            (&a, auth(&store.series)),
            (
                &b,
                ExemplarGrant {
                    window: range(30, 39),
                    ..auth(metric)
                },
            ),
            (&empty, auth(&store.sibling)),
        ],
        &store.pool,
        window(6, 30, 39),
        store.source(),
        budget,
    )
}

#[test]
fn shared_archives_keep_each_source_and_match_single_reads_and_originals() {
    let (store, metric) = fixture();
    let request = window(6, 30, 39);
    let result = batch(&store, &metric, BUDGET).unwrap();
    assert_eq!(store.gets(), 2);
    let stats = store.tier.cache_stats().unwrap();
    assert_eq!(stats.resident_bytes, 0);
    assert_eq!(
        stats.fetched_bytes,
        store
            .receipts
            .values()
            .map(|r| r.bytes() as u64)
            .sum::<u64>()
    );
    assert!(fs::read_dir(store.projection.path())
        .unwrap()
        .next()
        .is_none());
    assert_eq!(
        (result.owner, result.pod_uid, result.window),
        (OWNER, NEW.pod_uid, request.range)
    );
    assert_eq!(
        (result.plan().tablet, result.plan().watermark),
        (TABLET, request.watermark)
    );
    assert_eq!(result.sources().len(), 3);
    assert_eq!(result.plan().links.len(), 5);
    let ledger: [&[(i64, u64, &str, &str)]; 3] = [
        &[
            (30, 1, OTHER, SPAN),
            (35, 2, OTHER, SPAN),
            (37, 5, PAIR, MIXED_SPAN),
        ],
        &[(37, 5, PAIR, MIXED_SPAN), (38, 6, STAGED_TRACE, SPAN)],
        &[],
    ];
    let links = DataLinks::for_pods(OWNER, &store.history, &[TARGET]).unwrap();
    for (((id, binding, witnesses), def), expected) in result
        .sources()
        .zip([&store.series, &metric, &store.sibling])
        .zip(ledger)
    {
        assert_eq!((id, binding), (def.series_id, TARGET));
        let single = links
            .bind_exemplars(TABLET, def, TARGET)
            .unwrap()
            .read_tiered(auth(def), &store.pool, request, store.source(), BUDGET)
            .unwrap();
        assert_eq!(single.watermark, result.plan().watermark);
        assert_eq!(witnesses, single.links.as_slice());
        assert_eq!(witnesses.len(), expected.len());
        let raw = store.ordinary_for(def, request);
        if id == store.series.series_id {
            assert_eq!(raw.len(), 4);
            assert_eq!(raw[2].labels, raw[3].labels);
            assert_eq!((raw[2].origin.tablet_seq, raw[3].origin.tablet_seq), (5, 6));
        } else if id == metric.series_id {
            assert_eq!(raw.len(), 3);
            assert_eq!(raw[0].labels, exemplar(id, 36, "bad").labels);
        } else {
            assert!(raw.is_empty());
        }
        for (witness, &(ts, seq, trace, span)) in witnesses.iter().zip(expected) {
            let row = raw.iter().find(|row| row.timestamp_ms == ts).unwrap();
            assert_eq!(row.origin.tablet_seq, seq);
            assert_eq!(
                row.labels,
                [label("span_id", span), label("trace_id", trace)]
            );
            assert_eq!(witness.origin, row.origin);
            assert_eq!(
                (witness.trace_id.as_ref(), witness.span_id.as_ref()),
                (trace, span)
            );
            assert_eq!(
                witness.link.confirmed_by,
                MetricPoint {
                    series_id: id,
                    timestamp_ms: ts
                }
            );
            assert_eq!(
                (witness.link.owner, witness.link.pod_uid),
                (OWNER, NEW.pod_uid)
            );
            assert_eq!(
                (witness.link.binding, witness.link.window),
                (TARGET, request.range)
            );
        }
    }
    assert_eq!(store.gets(), 2 + 3 * 2);
    let pair = &result.plan().links[2..4];
    assert_ne!(pair[0].origin, pair[1].origin);
    assert_ne!(
        pair[0].link.confirmed_by.series_id,
        pair[1].link.confirmed_by.series_id
    );
}

#[test]
fn preflight_rejects_a_bad_final_grant_definition_history_or_target_before_get() {
    let store = Store::new(TRACE);
    let links = DataLinks::for_pods(OWNER, &store.history, &[TARGET]).unwrap();
    let a = links.bind_exemplars(TABLET, &store.series, TARGET).unwrap();
    let b = links
        .bind_exemplars(TABLET, &store.sibling, TARGET)
        .unwrap();
    let first = (&a, auth(&store.series));
    let last = auth(&store.sibling);
    let request = window(3, 30, 40);
    let read = |items: &[(&ExemplarLinks<'_>, ExemplarGrant<'static>)], req| {
        ExemplarLinks::read_tiered_batch(items, &store.pool, req, store.source(), BUDGET)
    };
    assert_eq!(read(&[], request), Err(LinkError::InvalidInput));
    assert_eq!(read(&[first, first], request), Err(LinkError::InvalidInput));
    assert_eq!(read(&[first; 17], request), Err(LinkError::Budget));
    for denied in [
        ExemplarGrant {
            owner: FOREIGN,
            ..last
        },
        ExemplarGrant {
            owner: EntityScope {
                namespace: "other",
                ..OWNER
            },
            ..last
        },
        ExemplarGrant {
            tablet: TabletId(2),
            ..last
        },
        ExemplarGrant {
            series_id: store.series.series_id,
            ..last
        },
        ExemplarGrant {
            window: range(30, 39),
            ..last
        },
        ExemplarGrant {
            pod_uid: OLD.pod_uid,
            ..last
        },
    ] {
        assert_eq!(
            read(&[first, (&b, denied)], request),
            Err(LinkError::Forbidden)
        );
    }
    let items = [first, (&b, last)];
    for range in [window(3, 20, 30), window(3, 39, 41), window(3, 10, 40)] {
        assert_eq!(read(&items, range), Err(LinkError::Unknown));
    }
    for cut in [2, 4] {
        assert_eq!(
            read(&items, window(cut, 30, 40)),
            Err(LinkError::Unavailable)
        );
    }
    // This sibling carries k8s_pod_uid=new even at an old-generation point.
    assert_eq!(
        read(
            &[(&a, store.old()), (&b, grant(last.series_id, OLD.pod_uid))],
            window(3, 10, 20)
        ),
        Err(LinkError::Unknown)
    );
    for def in [
        SeriesDef {
            series_id: last.series_id,
            ..store.series.clone()
        },
        SeriesDef {
            first_origin: OriginSeq::new(Epoch::FIRST, TabletSeq(2), 0),
            ..store.sibling.clone()
        },
    ] {
        let wrong = links.bind_exemplars(TABLET, &def, TARGET).unwrap();
        assert_eq!(
            read(&[first, (&wrong, last)], request),
            Err(LinkError::Unknown)
        );
    }
    let equivalent = history();
    let other = DataLinks::for_pods(OWNER, &equivalent, &[TARGET]).unwrap();
    let wrong = other
        .bind_exemplars(TABLET, &store.sibling, TARGET)
        .unwrap();
    assert_eq!(
        read(&[first, (&wrong, last)], request),
        Err(LinkError::Forbidden)
    );

    let redirected = traces(8, false, 20);
    let other = DataLinks::for_pods(OWNER, &store.history, &[redirected]).unwrap();
    let wrong = other
        .bind_exemplars(TABLET, &store.sibling, redirected)
        .unwrap();
    assert_eq!(
        read(&[first, (&wrong, last)], request),
        Err(LinkError::Unbound)
    );
    assert_eq!(store.gets(), 0);
}

#[test]
fn a_fully_empty_window_keeps_its_registered_sources_at_the_metadata_limit() {
    let store = Store::new(TRACE);
    let links = DataLinks::for_pods(OWNER, &store.history, &[TARGET]).unwrap();
    let a = links.bind_exemplars(TABLET, &store.series, TARGET).unwrap();
    let b = links
        .bind_exemplars(TABLET, &store.sibling, TARGET)
        .unwrap();
    let mut budget = BUDGET;
    budget.links.max_output_bytes = size_of::<TieredExemplarBatch<'_>>()
        + OWNER.namespace.len()
        + OWNER.cluster.unwrap().len()
        + NEW.pod_uid.len()
        + 2 * size_of::<(SeriesId, DataLinkBinding, Range<usize>)>();
    let result = ExemplarLinks::read_tiered_batch(
        &[(&b, auth(&store.sibling)), (&a, auth(&store.series))],
        &store.pool,
        window(3, 31, 35),
        store.source(),
        budget,
    )
    .unwrap();
    assert!(result.plan().links.is_empty());
    assert_eq!(
        result
            .sources()
            .map(|(id, _, rows)| (id, rows.len()))
            .collect::<Vec<_>>(),
        [(store.sibling.series_id, 0), (store.series.series_id, 0)]
    );
    assert_eq!(store.gets(), 0);
}

#[test]
fn each_binding_has_its_own_limit_and_a_committed_conflict_discards_the_prefix() {
    let (store, metric) = fixture();
    let read = |cut, left, right| {
        let left = traces(7, false, left);
        let right = traces(7, false, right);
        let first = DataLinks::for_pods(OWNER, &store.history, &[left]).unwrap();
        let second = DataLinks::for_pods(OWNER, &store.history, &[right]).unwrap();
        let a = first.bind_exemplars(TABLET, &store.series, left).unwrap();
        let b = second.bind_exemplars(TABLET, &metric, right).unwrap();
        ExemplarLinks::read_tiered_batch(
            &[(&a, auth(&store.series)), (&b, auth(&metric))],
            &store.pool,
            window(cut, 30, 39),
            store.source(),
            BUDGET,
        )
    };
    let ok = read(6, 3, 2).unwrap();
    assert_eq!(
        ok.sources()
            .map(|(_, target, rows)| (target, rows.len()))
            .collect::<Vec<_>>(),
        [(traces(7, false, 3), 3), (traces(7, false, 2), 2)]
    );
    assert_eq!(read(6, 2, 20), Err(LinkError::Budget));
    assert_eq!(read(6, 20, 1), Err(LinkError::Budget));
    store
        .pool
        .lock()
        .advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq(7))
        .unwrap();
    assert_eq!(read(6, 3, 2), Err(LinkError::Unavailable));
    assert_eq!(read(7, 3, 2), Err(LinkError::Unknown));
}

#[test]
fn one_union_budget_covers_index_probes_rows_gets_empty_sources_and_output() {
    let (store, metric) = fixture();
    let read = |budget| batch(&store, &metric, budget);
    let mut exact = BUDGET;
    exact.index.max_catalog_parts = 2;
    exact.query.max_examined_parts = 3 * 3 + 2 * 3;
    exact.query.max_candidates = 1 + 2 * 3;
    exact.limits.max_parts = 3;
    exact.limits.max_backfill_bytes = store.receipts.values().map(ArchivedPart::bytes).sum();
    // Whole L1s, L0 and staging, including other IDs, the pending tail,
    // duplicate points and the invalid pair. Only five references survive.
    exact.links.max_scanned = 4 + 7 + 3 + 5;
    exact.limits.max_selected_rows = exact.links.max_scanned as u64;
    exact.links.max_links = 5;
    let identity = OWNER.namespace.len() + OWNER.cluster.unwrap().len() + NEW.pod_uid.len();
    let fixed = size_of::<TieredExemplarBatch<'_>>()
        + identity
        + 3 * size_of::<(SeriesId, DataLinkBinding, Range<usize>)>();
    exact.links.max_output_bytes =
        fixed + 5 * (size_of::<ExemplarLink<'_>>() + identity + TRACE.len() + SPAN.len());
    assert_eq!(read(exact).unwrap().plan().links.len(), 5);
    assert_eq!(store.gets(), 2);

    let mut short = exact;
    short.index.max_catalog_parts -= 1;
    assert_eq!(read(short), Err(LinkError::Budget));
    short = exact;
    short.query.max_examined_parts -= 1;
    assert_eq!(read(short), Err(LinkError::Budget));
    short = exact;
    short.query.max_candidates -= 1;
    assert_eq!(read(short), Err(LinkError::Budget));
    short = exact;
    short.links.max_scanned -= 1;
    assert_eq!(read(short), Err(LinkError::Budget));
    short = exact;
    short.links.timeout = Duration::ZERO;
    assert_eq!(read(short), Err(LinkError::Budget));
    short = exact;
    short.links.max_output_bytes = fixed - 1;
    assert_eq!(read(short), Err(LinkError::Budget));
    for limits in [
        WindowLimits {
            max_parts: 2,
            ..exact.limits
        },
        WindowLimits {
            max_selected_rows: 18,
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
    ] {
        assert!(read(TieredExemplarBudget { limits, ..exact }).is_err());
    }
    assert_eq!(store.gets(), 2);
    // Both series fit either budget individually.
    short = exact;
    short.links.max_links -= 1;
    assert_eq!(read(short), Err(LinkError::Budget));
    short = exact;
    short.links.max_output_bytes -= 1;
    assert_eq!(read(short), Err(LinkError::Budget));
}

#[test]
fn the_last_object_is_mandatory_even_with_intact_originals() {
    let (store, metric) = fixture();
    let request = window(6, 30, 39);
    let links = DataLinks::for_pods(OWNER, &store.history, &[TARGET]).unwrap();
    let a = links.bind_exemplars(TABLET, &store.series, TARGET).unwrap();
    let b = links.bind_exemplars(TABLET, &metric, TARGET).unwrap();
    let read = |source: ColdWindowSource<'_, DirectoryObjects>| {
        ExemplarLinks::read_tiered_batch(
            &[(&a, auth(&store.series)), (&b, auth(&metric))],
            &store.pool,
            request,
            source,
            BUDGET,
        )
    };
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
    let junk = store.projection.path().join("extra");
    fs::write(&junk, b"nonempty").unwrap();
    assert!(read(store.source()).is_err());
    fs::remove_file(junk).unwrap();
    let (&key, first) = store.receipts.first_key_value().unwrap();
    let partial = BTreeMap::from([(key, first.clone())]);
    assert!(read(ColdWindowSource {
        receipts: &partial,
        ..store.source()
    })
    .is_err());
    assert_eq!(store.gets(), 0);

    let originals = [&store.series, &metric].map(|def| store.ordinary_for(def, request));
    let last = store.receipts.values().next_back().unwrap();
    let object = store.objects.path().join(last.object_name());
    let mut bytes = fs::read(&object).unwrap();
    bytes[0] ^= 1;
    fs::write(&object, bytes).unwrap();
    assert_eq!(read(store.source()), Err(LinkError::Unavailable));
    assert_eq!(store.gets(), 2);
    assert_eq!(
        store.tier.cache_stats().unwrap().fetched_bytes,
        first.bytes() as u64
    );
    fs::remove_file(object).unwrap();
    assert_eq!(read(store.source()), Err(LinkError::Unavailable));
    assert_eq!(store.gets(), 4);
    assert_eq!(
        [&store.series, &metric].map(|def| store.ordinary_for(def, request)),
        originals
    );
}

// Switch for a single acquisition, including just after native validation.
// The two real pools have equal series, cuts, catalog numbers and contents.
struct Swap<'a> {
    store: &'a Store,
    other: &'a Store,
    after_gets: u64,
    at: usize,
    locks: Cell<usize>,
}

impl SharedPoolLock<RealFs, SimClock> for Swap<'_> {
    type Guard<'a>
        = MutexGuard<'a, Pool>
    where
        Self: 'a;

    fn lock_exclusive(&self) -> Self::Guard<'_> {
        self.try_lock_exclusive()
            .expect("unexpected nested pool lock")
    }

    fn try_lock_exclusive(&self) -> Option<Self::Guard<'_>> {
        if self.store.gets() == self.after_gets {
            self.locks.set(self.locks.get() + 1);
            if self.locks.get() == self.at {
                return self.other.pool.try_lock();
            }
        }
        self.store.pool.try_lock()
    }
}

#[test]
fn switching_pools_before_planning_or_after_the_final_native_check_fails_closed() {
    let other = Store::new(TRACE);
    for (after_gets, at) in [(0, 2), (0, 3), (1, 1), (1, 2)] {
        let store = Store::new(TRACE);
        let links = DataLinks::for_pods(OWNER, &store.history, &[TARGET]).unwrap();
        let a = links.bind_exemplars(TABLET, &store.series, TARGET).unwrap();
        let b = links
            .bind_exemplars(TABLET, &store.sibling, TARGET)
            .unwrap();
        let pool = Swap {
            store: &store,
            other: &other,
            after_gets,
            at,
            locks: Cell::new(0),
        };
        let result = ExemplarLinks::read_tiered_batch(
            &[(&a, auth(&store.series)), (&b, auth(&store.sibling))],
            &pool,
            window(3, 30, 40),
            store.source(),
            BUDGET,
        );
        assert_eq!(result, Err(LinkError::Unavailable));
        assert_eq!((pool.locks.get(), store.gets()), (at, after_gets));
    }
}
