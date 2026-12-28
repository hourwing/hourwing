// SPDX-License-Identifier: Apache-2.0
//! Two metrics, a reused endpoint and a final placement with no visible rows.

#[path = "combined/revalidate.rs"]
mod revalidate;

use super::*;
use hourwing_cluster::entity_links::exemplars::{
    tiered::batch::combined::TieredCombinedBatch,
    tiered::segments::combined::{CombinedSegmentGrants, TieredCombinedSegments},
    ExemplarLinks,
};
use hourwing_tablet_contract::CommittedReadView;
use hourwing_tablet_store::store_pool::cold_index::window::entity::ColdPodRequest;
use std::ops::Range;

const SECOND: &str = "http_request_duration_seconds";
const MIXED: &str = "AbCdEf0123456789AbCdEf0123456789";
const MIXED_SPAN: &str = "ABcdEf0123456789";
const EMPTY: PodPlacement<'static> = PodPlacement {
    from_ms: 42,
    until_ms: Some(45),
    node_uid: "node-4",
    ..OLD
};
const LIMITS: TieredExemplarBudget = TieredExemplarBudget {
    query: ColdQueryBudget {
        max_examined_parts: 256,
        max_index_blocks: 128,
        max_candidates: 64,
    },
    limits: WindowLimits {
        max_parts: 32,
        max_selected_rows: 256,
        max_series_quota: 24,
        ..BUDGET.limits
    },
    ..BUDGET
};
type Grants = BTreeMap<SeriesId, CombinedSegmentGrants<'static>>;

struct Fixture {
    store: Store,
    second: SeriesDef,
}

impl Fixture {
    fn new() -> Self {
        let mut store = with_paths(&[EMPTY, REUSED, RETURNED, OLD]);
        let a = store.series.series_id;
        let mut pool = store.pool.lock();
        // The first metric is endpoint-only. The second also carries the
        // reused name. Both physical IDs span both generations.
        let def = define(&mut pool, OWNER.scope, &[("__name__", SECOND)]);
        let b = def.series_id;
        let mut pair = exemplar(b, 10, MIXED);
        pair.labels[0] = label("span_id", MIXED_SPAN);
        write(
            &mut pool,
            vec![def],
            &[(a, 11), (a, 20), (a, 31), (b, 11), (b, 20), (b, 31)],
            vec![pair, exemplar(b, 21, STAGED_TRACE), exemplar(b, 30, OTHER)],
            true,
        );
        // A mixed archive alongside the original exemplar-only archive.
        let sealed = pool.sim_step_checkpoint_l0().unwrap();
        let parts = pool.sim_step_compact_l0_to_l1(sealed[0].part_id).unwrap();
        assert_eq!(parts.len(), 1);
        let part = parts.into_iter().next().unwrap();
        assert!(part.sample_count > 0 && part.exemplar_count > 0);
        let id = part.part_id;
        let receipt = store
            .tier
            .try_archive(store.root.path(), part)
            .unwrap()
            .recv_timeout(Duration::from_secs(10))
            .unwrap()
            .unwrap();
        assert!(store.receipts.insert(id, receipt).is_none());
        write(
            &mut pool,
            vec![],
            &[(a, 31), (b, 35)],
            vec![exemplar(b, 35, MIXED)],
            true,
        );
        // Neither the pending conflict nor either column at 42 may escape.
        write(
            &mut pool,
            vec![],
            &[(a, 31), (b, 42)],
            vec![exemplar(b, 35, OTHER), exemplar(b, 42, TRACE)],
            false,
        );
        let second = durable(&pool, b);
        drop(pool);
        Self { store, second }
    }

    fn grants(&self, uid: &'static str, windows: &[L1Window]) -> Grants {
        [
            (self.store.series.series_id, METRIC),
            (self.second.series_id, SECOND),
        ]
        .into_iter()
        .map(|(id, metric)| {
            let samples = windows
                .iter()
                .map(|&window| ColdPodRequest {
                    owner: OWNER,
                    pod_uid: uid,
                    metric,
                    window,
                })
                .collect();
            let exemplars = windows
                .iter()
                .map(|w| ExemplarGrant {
                    window: w.range,
                    ..grant(id, uid)
                })
                .collect();
            (id, CombinedSegmentGrants { samples, exemplars })
        })
        .collect()
    }

    fn read(
        &self,
        pool: &impl SharedPoolLock<RealFs, SimClock>,
        uid: &str,
        grants: &Grants,
        request: L1Window,
        budget: TieredExemplarBudget,
    ) -> Result<TieredCombinedSegments<'static>, LinkError> {
        let links = DataLinks::for_pods(OWNER, &self.store.history, &[TARGET])?;
        let a = links.bind_exemplars(TABLET, &self.store.series, TARGET)?;
        let b = links.bind_exemplars(TABLET, &self.second, TARGET)?;
        ExemplarLinks::read_tiered_segments_combined(
            &[&b, &a],
            uid,
            grants,
            pool,
            request,
            self.store.source(),
            budget,
        )
    }
}

fn placements() -> [L1Window; 3] {
    [window(6, 10, 20), window(6, 30, 40), window(6, 42, 45)]
}

#[test]
fn shared_gets_match_single_batches_and_originals_without_crossing_uid_or_gaps() {
    let f = Fixture::new();
    let store = &f.store;
    let request = window(6, 9, 46);
    let uid = OLD.pod_uid;
    let (a, b) = (store.series.series_id, f.second.series_id);
    let mut grants = f.grants(uid, &placements());
    // Different policy boundaries must not create or merge placements.
    let mut wide = f.grants(uid, &[request]);
    grants.get_mut(&a).unwrap().samples = wide.remove(&a).unwrap().samples;
    grants.get_mut(&b).unwrap().exemplars = wide.remove(&b).unwrap().exemplars;
    let out = f.read(&store.pool, uid, &grants, request, LIMITS).unwrap();
    assert_eq!((out.owner, out.pod_uid, out.tablet), (OWNER, uid, TABLET));
    assert_eq!(
        (out.window, out.watermark),
        (request.range, request.watermark)
    );
    assert_eq!(out.manifest_seq, store.pool.lock().manifest_seq());
    assert_eq!(
        out.directory_reset_gen,
        store
            .pool
            .lock()
            .tablet_directory_reset_gen(TABLET)
            .unwrap()
    );
    assert_eq!(out.segments().len(), 3);
    assert_eq!(
        out.unconfirmed_ranges().collect::<Vec<_>>(),
        [range(9, 10), range(20, 30), range(40, 42), range(45, 46)]
    );
    let bytes: usize = store.receipts.values().map(ArchivedPart::bytes).sum();
    let stats = store.tier.cache_stats().unwrap();
    assert_eq!(
        (stats.object_gets, stats.fetched_bytes),
        (4, 2 * bytes as u64)
    );
    let links = DataLinks::for_pods(OWNER, &store.history, &[TARGET]).unwrap();
    let first = links.bind_exemplars(TABLET, &store.series, TARGET).unwrap();
    let second = links.bind_exemplars(TABLET, &f.second, TARGET).unwrap();
    let view = store
        .pool
        .lock()
        .open_read_view(TABLET, OWNER.scope, request.watermark)
        .unwrap();
    for ((range, batch), w) in out.segments().zip(placements()) {
        assert_eq!(range, w.range);
        let samples = f
            .grants(uid, &[w])
            .into_iter()
            .map(|(id, g)| (id, g.samples[0]))
            .collect();
        let single = ExemplarLinks::read_tiered_batch_combined(
            &[(&second, grant(b, uid)), (&first, grant(a, uid))],
            &samples,
            &store.pool,
            w,
            store.source(),
            LIMITS,
        )
        .unwrap();
        assert_eq!(batch, &single);
        assert_eq!(batch.exemplars().plan().watermark, request.watermark);
        assert_eq!(batch.sources().len(), 2);
        for ((id, binding, rows, refs), expected) in batch.sources().zip([b, a]) {
            assert_eq!((id, binding), (expected, TARGET));
            assert_eq!(
                rows,
                view.query_series_samples(id, range).unwrap().as_slice()
            );
            if range.min_ts == EMPTY.from_ms {
                assert!(rows.is_empty() && refs.is_empty());
            }
            for witness in refs {
                assert_eq!((witness.link.pod_uid, witness.link.window), (uid, range));
                assert_eq!(witness.link.confirmed_by.series_id, id);
            }
        }
    }
    let (_, first) = out.segments().next().unwrap();
    let (_, _, rows, refs) = first.sources().next().unwrap();
    assert_eq!(rows[0].timestamp_ms, 11);
    assert_eq!(refs[0].link.confirmed_by.timestamp_ms, 10);
    assert_eq!(refs[0].origin.tablet_seq, 5);
    assert_eq!(
        (refs[0].trace_id.as_ref(), refs[0].span_id.as_ref()),
        (MIXED, MIXED_SPAN)
    );
    let (_, later) = out.segments().nth(1).unwrap();
    assert_eq!(later.sources().nth(1).unwrap().2[0].origin.tablet_seq, 6);
    assert_eq!(store.gets(), 8);

    let other = REUSED.pod_uid;
    let reused = f
        .read(
            &store.pool,
            other,
            &f.grants(other, &[request]),
            request,
            LIMITS,
        )
        .unwrap();
    assert_eq!(reused.segments().len(), 1);
    let (covered, batch) = reused.segments().next().unwrap();
    assert_eq!(covered, range(20, 30));
    for ((id, _, rows, refs), expected) in batch.sources().zip([(b, 21), (a, 20)]) {
        assert_eq!((rows.len(), refs.len()), (1, 1));
        assert_eq!(rows[0].timestamp_ms, 20);
        assert_eq!((id, refs[0].link.confirmed_by.timestamp_ms), expected);
        assert_eq!(refs[0].link.pod_uid, other);
    }
}

#[test]
fn missing_or_wrong_last_grant_refuses_both_columns_before_the_first_get() {
    let mut f = Fixture::new();
    let uid = OLD.pod_uid;
    let request = window(6, 9, 46);
    let id = f.store.series.series_id;
    for i in 0..10 {
        let mut grants = f.grants(uid, &placements());
        let last = grants.get_mut(&id).unwrap();
        match i {
            0 => last.samples.truncate(2),
            1 => last.exemplars.truncate(2),
            2 => last.samples[2].metric = SECOND,
            3 => last.samples[2].pod_uid = NEW.pod_uid,
            4 => last.samples[2].window = window(5, 42, 45),
            5 => last.exemplars[2].series_id = f.second.series_id,
            6 => last.exemplars[2].pod_uid = NEW.pod_uid,
            7 => last.exemplars[2].window = range(43, 45),
            8 => last.samples[2].owner = FOREIGN,
            _ => last.samples[2].window = window(6, 39, 45),
        }
        assert_eq!(
            f.read(&f.store.pool, uid, &grants, request, LIMITS),
            Err(LinkError::Forbidden)
        );
    }
    for old in [window(5, 9, 46), window(7, 9, 46)] {
        assert_eq!(
            f.read(&f.store.pool, uid, &f.grants(uid, &[old]), old, LIMITS),
            Err(LinkError::Unavailable)
        );
    }
    // Only the endpoint-only metric follows this rename. Returning the
    // intersection would silently lose the second confirmed placement.
    let renamed = PodPlacement {
        pod: "checkout-1",
        ..RETURNED
    };
    f.store.history = EntityHistory::build(OWNER, &[OLD, REUSED, renamed, EMPTY], 1 << 20).unwrap();
    assert_eq!(
        f.read(
            &f.store.pool,
            uid,
            &f.grants(uid, &[request]),
            request,
            LIMITS
        ),
        Err(LinkError::Unknown)
    );
    assert_eq!(f.store.gets(), 0);
}

#[test]
fn index_scans_output_and_repeated_archive_reads_share_one_allowance() {
    let f = Fixture::new();
    let store = &f.store;
    let uid = OLD.pod_uid;
    let request = window(6, 9, 46);
    let grants = f.grants(uid, &[request]);
    let run = |budget| f.read(&store.pool, uid, &grants, request, budget);
    let mut exact = LIMITS;
    exact.index.max_catalog_parts = 2 * 3;
    exact.limits.max_backfill_bytes = 2 * store
        .receipts
        .values()
        .map(ArchivedPart::bytes)
        .sum::<usize>();
    exact.links.max_links = 10;
    let identity = OWNER.namespace.len() + OWNER.cluster.unwrap().len() + uid.len();
    let per_batch = size_of::<TieredCombinedBatch<'_>>()
        + identity
        + 2 * size_of::<(SeriesId, DataLinkBinding, Range<usize>)>()
        + 5 * (size_of::<ExemplarLink<'_>>() + identity + TRACE.len() + SPAN.len());
    exact.links.max_output_bytes =
        size_of::<TieredCombinedSegments<'_>>() + identity + 3 * per_batch;
    let out = run(exact).unwrap();
    assert_eq!(
        out.segments()
            .map(|(_, b)| b.exemplars().plan().links.len())
            .collect::<Vec<_>>(),
        [5, 5, 0]
    );
    assert_eq!(store.gets(), 4);
    let mut short = exact;
    short.index.max_catalog_parts -= 1;
    assert_eq!(run(short), Err(LinkError::Budget));
    short = exact;
    short.links.timeout = Duration::ZERO;
    assert_eq!(run(short), Err(LinkError::Budget));
    short = exact;
    short.links.max_scanned = 24; // the first two archives alone contain more than eight rows
    assert!(run(short).is_err());
    short = exact;
    short.query.max_candidates = 12;
    assert_eq!(run(short), Err(LinkError::Budget));
    short = exact;
    short.limits.max_payload_bytes = 1;
    assert_eq!(run(short), Err(LinkError::Budget));
    assert_eq!(store.gets(), 4);
    short = exact;
    short.limits.max_backfill_bytes -= 1;
    assert!(run(short).is_err());
    assert_eq!(store.gets(), 6);
    short = exact;
    short.links.max_links -= 1;
    assert_eq!(run(short), Err(LinkError::Budget));
    short = exact;
    short.links.max_output_bytes -= 1;
    assert_eq!(run(short), Err(LinkError::Budget));

    // Each interval alone fits this target, but the endpoint has seven
    // links across placements. The other metric cannot lend its spare slots.
    let target = traces(7, false, 5);
    let links = DataLinks::for_pods(OWNER, &store.history, &[target]).unwrap();
    let a = links.bind_exemplars(TABLET, &store.series, target).unwrap();
    let b = links.bind_exemplars(TABLET, &f.second, target).unwrap();
    assert_eq!(
        ExemplarLinks::read_tiered_segments_combined(
            &[&b, &a],
            uid,
            &grants,
            &store.pool,
            request,
            store.source(),
            exact,
        ),
        Err(LinkError::Budget)
    );
}

#[test]
fn damaged_second_read_or_pool_swap_after_the_final_batch_rejects_everything() {
    let identical = Fixture::new();
    let other = Store::new(OTHER);
    for (end, after_gets, change, attempts) in [
        (40, 2, Change::WrongObject(&other), 3),
        (40, 2, Change::Swap(&identical.store, 3), 2),
        (40, 4, Change::Swap(&identical.store, 3), 4),
        // The empty third interval adds five acquisitions and no GET.
        (46, 4, Change::Swap(&identical.store, 8), 4),
    ] {
        let f = Fixture::new();
        let pool = Interleave {
            store: &f.store,
            after_gets,
            change,
            locks: Cell::new(0),
        };
        // After the native and single-batch rechecks, the third acquisition
        // is the next segment's admission or the final outer recheck.
        let uid = OLD.pod_uid;
        let request = window(6, 9, end);
        assert_eq!(
            f.read(&pool, uid, &f.grants(uid, &[request]), request, LIMITS),
            Err(LinkError::Unavailable)
        );
        assert_eq!(f.store.gets(), attempts);
    }
}
