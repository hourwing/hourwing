// SPDX-License-Identifier: Apache-2.0
//! Real archive GETs and independent evidence for both columns.

use super::*;
use hourwing_cluster::entity_links::exemplars::tiered::batch::combined::TieredCombinedBatch;
use hourwing_tablet_contract::CommittedReadView;
use hourwing_tablet_store::{
    cold_s3::{S3Method, S3Objects},
    l1_part::cold::PartObjects,
    store_pool::cold_index::window::entity::ColdPodRequest,
};
use std::io;

fn mixed() -> (Store, SeriesDef) {
    let mut store = Store::new(TRACE);
    let a = store.series.series_id;
    let alias = store.sibling.series_id;
    let b = archive_pair(&mut store, &[(a, 31), (a, 37), (alias, 32)]);
    let mut pool = store.pool.lock();
    // Replace the archived sample, leaving its same-time witness untouched.
    // The start predates this placement and must not be clipped to it.
    let batch = NodeWriteBatch {
        sub_batches: vec![TabletWriteSubBatch {
            tablet_id: TABLET,
            epoch: Epoch::FIRST,
            scope_id: OWNER.scope,
            sub_batch_id: SubBatchId(6),
            payload_sha256: [6; 32],
            series_defs: vec![],
            samples: vec![(a, 37, SampleValue::Float(-0.0))],
            exemplars: vec![exemplar(b, 36, "bad"), exemplar(b, 38, STAGED_TRACE)],
        }],
    };
    let out = pool.submit_node_write_batch_with_starts(batch, &[vec![29]]);
    assert!(matches!(out.results.as_slice(), [Ok(_)]), "{out:?}");
    pool.advance_committed_seq(TABLET, Epoch::FIRST, TabletSeq(6))
        .unwrap();
    // Neither the later sample nor the conflicting trace is committed.
    write(
        &mut pool,
        vec![],
        &[(a, 37)],
        vec![exemplar(b, 37, OTHER)],
        false,
    );
    let metric = durable(&pool, b);
    drop(pool);
    assert_eq!(store.gets(), 0);
    (store, metric)
}

fn sample(window: L1Window, metric: &'static str) -> ColdPodRequest<'static> {
    ColdPodRequest {
        window,
        owner: OWNER,
        pod_uid: NEW.pod_uid,
        metric,
    }
}

fn read(
    store: &Store,
    metric: &SeriesDef,
    pool: &impl SharedPoolLock<RealFs, SimClock>,
    budget: TieredExemplarBudget,
) -> Result<TieredCombinedBatch<'static>, LinkError> {
    let request = window(6, 30, 39);
    let samples = BTreeMap::from([
        (store.series.series_id, sample(request, METRIC)),
        (store.sibling.series_id, sample(request, METRIC)),
        (
            metric.series_id,
            sample(request, "http_request_duration_seconds"),
        ),
    ]);
    let links = DataLinks::for_pods(OWNER, &store.history, &[TARGET])?;
    let a = links.bind_exemplars(TABLET, &store.series, TARGET)?;
    let b = links.bind_exemplars(TABLET, metric, TARGET)?;
    let alias = links.bind_exemplars(TABLET, &store.sibling, TARGET)?;
    ExemplarLinks::read_tiered_batch_combined(
        &[
            (&a, auth(&store.series)),
            (&b, auth(metric)),
            (&alias, auth(&store.sibling)),
        ],
        &samples,
        pool,
        request,
        store.source(),
        budget,
    )
}

#[test]
fn one_get_per_shared_object_matches_both_original_columns_and_the_link_plan() {
    let (store, metric) = mixed();
    let request = window(6, 30, 39);
    let result = read(&store, &metric, &store.pool, BUDGET).unwrap();
    let bytes: usize = store.receipts.values().map(ArchivedPart::bytes).sum();
    let stats = store.tier.cache_stats().unwrap();
    assert_eq!((stats.object_gets, stats.fetched_bytes), (2, bytes as u64));
    assert_eq!(stats.resident_bytes, 0);
    assert_eq!(result.l1.archive_bindings, 2);
    assert_eq!(result.l1.touched_parts, 2);
    assert_eq!(result.l1.archived_parts, 2);
    assert_eq!(result.l1.local_parts, 0);
    assert_eq!(result.l1.backfill_bytes, bytes);
    let view = store
        .pool
        .lock()
        .open_read_view(TABLET, OWNER.scope, request.watermark)
        .unwrap();
    assert_eq!(view.watermark(), request.watermark);
    assert_eq!(result.exemplars().plan().watermark, view.watermark());
    assert_eq!(result.sources().len(), 3);
    let expected = [
        (&store.series, 2, 3),
        (&metric, 0, 2),
        (&store.sibling, 1, 0),
    ];
    for ((id, binding, samples, links), (def, n, m)) in result.sources().zip(expected) {
        assert_eq!((id, binding), (def.series_id, TARGET));
        assert_eq!((samples.len(), links.len()), (n, m));
        let originals = view.query_series_samples(id, request.range).unwrap();
        assert_eq!(samples, originals.as_slice());
        let points = view.query_series_exemplars(id, request.range).unwrap();
        for witness in links {
            let point = witness.link.confirmed_by;
            assert_eq!(point.series_id, id);
            let row = points
                .iter()
                .find(|row| row.timestamp_ms == point.timestamp_ms)
                .unwrap();
            assert_eq!(witness.origin, row.origin);
            assert_eq!(
                row.labels,
                [
                    label("span_id", &witness.span_id),
                    label("trace_id", &witness.trace_id)
                ]
            );
        }
    }
    let (_, _, samples, links) = result.sources().next().unwrap();
    let winner = &samples[1];
    assert_eq!((winner.timestamp_ms, winner.start_timestamp_ms), (37, 29));
    assert_eq!(winner.origin, OriginSeq::new(Epoch::FIRST, TabletSeq(6), 0));
    assert!(matches!(&winner.value, SampleValue::Float(v) if v.to_bits() == (-0.0_f64).to_bits()));
    assert_eq!(links[2].link.confirmed_by.timestamp_ms, 37);
    assert_eq!(links[2].origin.tablet_seq, 5);
    assert_eq!(
        (links[2].trace_id.as_ref(), links[2].span_id.as_ref()),
        (PAIR, MIXED_SPAN)
    );
    assert_eq!(store.gets(), 2);
    assert_eq!(result.exemplars(), &batch(&store, &metric, BUDGET).unwrap());
    assert_eq!(store.gets(), 4);
}

#[test]
fn neither_policy_can_supply_the_other_even_for_an_empty_final_series() {
    let store = Store::new(TRACE);
    let links = DataLinks::for_pods(OWNER, &store.history, &[TARGET]).unwrap();
    let a = links.bind_exemplars(TABLET, &store.series, TARGET).unwrap();
    let b = links
        .bind_exemplars(TABLET, &store.sibling, TARGET)
        .unwrap();
    let last = auth(&store.sibling);
    let run = |request, sample_b, trace_b| {
        let mut policy = BTreeMap::from([(store.series.series_id, sample(request, METRIC))]);
        if let Some(grant) = sample_b {
            policy.insert(store.sibling.series_id, grant);
        }
        ExemplarLinks::read_tiered_batch_combined(
            &[(&a, auth(&store.series)), (&b, trace_b)],
            &policy,
            &store.pool,
            request,
            store.source(),
            BUDGET,
        )
    };
    let request = window(3, 30, 39);
    let good = sample(request, METRIC);
    assert_eq!(run(request, None, last), Err(LinkError::Forbidden));
    for denied in [
        ColdPodRequest {
            owner: FOREIGN,
            ..good
        },
        ColdPodRequest {
            owner: EntityScope {
                namespace: "other",
                ..OWNER
            },
            ..good
        },
        ColdPodRequest {
            pod_uid: OLD.pod_uid,
            ..good
        },
        sample(request, "different_metric"),
        sample(window(3, 30, 40), METRIC),
        sample(window(3, 30, 38), METRIC),
        sample(window(2, 30, 39), METRIC),
        sample(
            L1Window {
                tablet_id: TabletId(2),
                ..request
            },
            METRIC,
        ),
        sample(
            L1Window {
                scope_id: FOREIGN.scope,
                ..request
            },
            METRIC,
        ),
    ] {
        assert_eq!(run(request, Some(denied), last), Err(LinkError::Forbidden));
    }
    for denied in [
        ExemplarGrant {
            pod_uid: OLD.pod_uid,
            ..last
        },
        ExemplarGrant {
            window: range(30, 38),
            ..last
        },
        ExemplarGrant {
            series_id: store.series.series_id,
            ..last
        },
    ] {
        assert_eq!(run(request, Some(good), denied), Err(LinkError::Forbidden));
    }
    // Reused endpoint, deletion gap or a move with an unchanged UID.
    for req in [window(3, 10, 20), window(3, 10, 40), window(3, 39, 41)] {
        assert_eq!(
            run(req, Some(sample(req, METRIC)), last),
            Err(LinkError::Unknown)
        );
    }
    for req in [window(2, 30, 39), window(4, 30, 39)] {
        assert_eq!(
            run(req, Some(sample(req, METRIC)), last),
            Err(LinkError::Unavailable)
        );
    }
    assert_eq!(store.gets(), 0);
}

#[test]
fn both_columns_pay_one_budget_and_neither_survives_a_shortfall() {
    let (store, metric) = mixed();
    let run = |budget| read(&store, &metric, &store.pool, budget);
    let mut exact = BUDGET;
    // One sample L1 pin, one exemplar L0 pin and both archives per ID.
    exact.query.max_candidates = 1 + 1 + 2 * 3;
    // Two archives, one exemplar L0 and both staging vectors. The pending
    // sample and exemplar each occupy a slot before origin filtering.
    exact.links.max_scanned = 4 + (7 + 3) + 3 + 3 + 2;
    exact.links.max_links = 5;
    let identity = OWNER.namespace.len() + OWNER.cluster.unwrap().len() + NEW.pod_uid.len();
    exact.links.max_output_bytes = size_of::<TieredCombinedBatch<'_>>()
        + identity
        + 3 * size_of::<(SeriesId, DataLinkBinding, Range<usize>)>()
        + 5 * (size_of::<ExemplarLink<'_>>() + identity + TRACE.len() + SPAN.len());
    exact.limits.max_backfill_bytes = store.receipts.values().map(ArchivedPart::bytes).sum();
    assert_eq!(run(exact).unwrap().exemplars().plan().links.len(), 5);
    assert_eq!(store.gets(), 2);
    let mut short = exact;
    short.query.max_candidates -= 1;
    assert_eq!(run(short), Err(LinkError::Budget));
    short = exact;
    short.links.max_scanned -= 1;
    assert!(run(short).is_err());
    short = exact;
    short.limits.max_backfill_bytes -= 1;
    assert!(run(short).is_err());
    short = exact;
    short.limits.max_payload_bytes = 1;
    assert_eq!(run(short), Err(LinkError::Budget));
    assert_eq!(store.gets(), 2);
    short = exact;
    short.limits.max_series_quota = 1;
    assert_eq!(run(short), Err(LinkError::Budget));
    short = exact;
    short.links.max_output_bytes -= 1;
    assert_eq!(run(short), Err(LinkError::Budget));
    short = exact;
    short.links.max_links -= 1;
    assert_eq!(run(short), Err(LinkError::Budget));
}

#[test]
fn replacing_the_pool_on_any_recheck_discards_the_batch() {
    let (other, _) = mixed();
    for (after_gets, at) in [(0, 2), (0, 3), (2, 1), (2, 2)] {
        let (store, metric) = mixed();
        let pool = Swap {
            store: &store,
            other: &other,
            after_gets,
            at,
            locks: Cell::new(0),
        };
        assert_eq!(
            read(&store, &metric, &pool, BUDGET),
            Err(LinkError::Unavailable)
        );
        assert_eq!((pool.locks.get(), store.gets()), (at, after_gets));
    }
}

#[test]
fn a_corrupt_last_archive_cannot_fall_back_to_originals_or_return_hot_rows() {
    let (store, metric) = mixed();
    let first = store.receipts.values().next().unwrap();
    let last = store.receipts.values().next_back().unwrap();
    let object = store.objects.path().join(last.object_name());
    let mut bytes = fs::read(&object).unwrap();
    bytes[0] ^= 1;
    fs::write(object, bytes).unwrap();
    assert_eq!(
        read(&store, &metric, &store.pool, BUDGET),
        Err(LinkError::Unavailable)
    );
    assert_eq!(store.gets(), 2);
    assert_eq!(
        store.tier.cache_stats().unwrap().fetched_bytes,
        first.bytes() as u64
    );
}

struct MemoryObjects(BTreeMap<String, Vec<u8>>);

impl PartObjects for MemoryObjects {
    fn put_if_absent(&self, _: &ArchivedPart, _: &[u8]) -> io::Result<()> {
        panic!("unexpected object write during a query")
    }

    fn get(&self, part: &ArchivedPart, dst: &mut [u8]) -> io::Result<()> {
        let bytes = &self.0[&part.object_name()];
        if bytes.len() != dst.len() {
            return Err(io::ErrorKind::InvalidData.into());
        }
        dst.copy_from_slice(bytes);
        Ok(())
    }
}

#[test]
fn host_objects_match_both_columns_and_a_wrong_last_object_discards_everything() {
    let (store, metric) = mixed();
    let request = window(6, 30, 39);
    let links = DataLinks::for_pods(OWNER, &store.history, &[TARGET]).unwrap();
    let a = links.bind_exemplars(TABLET, &store.series, TARGET).unwrap();
    let b = links.bind_exemplars(TABLET, &metric, TARGET).unwrap();
    let requests = [(&a, auth(&store.series)), (&b, auth(&metric))];
    let samples = BTreeMap::from([
        (store.series.series_id, sample(request, METRIC)),
        (
            metric.series_id,
            sample(request, "http_request_duration_seconds"),
        ),
    ]);
    let expected = ExemplarLinks::read_tiered_batch_combined(
        &requests,
        &samples,
        &store.pool,
        request,
        store.source(),
        BUDGET,
    )
    .unwrap();
    let mut bodies = BTreeMap::new();
    for receipt in store.receipts.values() {
        let key = receipt.object_name();
        let bytes = fs::read(store.objects.path().join(&key)).unwrap();
        bodies.insert(key, bytes);
    }
    let run = |bodies, cache| {
        let tier = ColdTier::start_with_cache_stats(
            MemoryObjects(bodies),
            BUDGET.limits.max_part_bytes,
            cache,
        )
        .unwrap();
        let result = ExemplarLinks::read_tiered_batch_combined_with_objects(
            &requests,
            &samples,
            &store.pool,
            request,
            ColdWindowSource {
                local_root: store.projection.path(),
                tier: &tier,
                receipts: &store.receipts,
            },
            BUDGET,
        );
        (result, tier.cache_stats().unwrap())
    };
    let (cached, stats) = run(bodies.clone(), 1);
    assert_eq!(cached, Err(LinkError::InvalidInput));
    assert_eq!(stats.object_gets, 0);
    let (result, stats) = run(bodies.clone(), 0);
    assert_eq!(result.unwrap(), expected);
    assert_eq!((stats.object_gets, stats.resident_bytes), (2, 0));
    let first = store.receipts.values().next().unwrap();
    let last = store.receipts.values().next_back().unwrap();
    bodies.insert(last.object_name(), bodies[&first.object_name()].clone());
    let (wrong, stats) = run(bodies, 0);
    assert_eq!(wrong, Err(LinkError::Unavailable));
    assert_eq!((stats.object_gets, stats.verify_failures), (2, 1));
    assert_eq!(stats.fetched_bytes, first.bytes() as u64);
    assert_eq!(store.gets(), 2);
}

#[test]
fn s3_lookup_requires_both_grants_and_runs_outside_the_pool_lock() {
    let store = Store::new(TRACE);
    let request = window(3, 30, 39);
    let links = DataLinks::for_pods(OWNER, &store.history, &[TARGET]).unwrap();
    let bound = links.bind_exemplars(TABLET, &store.series, TARGET).unwrap();
    let pool = Arc::new(store.pool);
    let probe = pool.clone();
    let (called, observed) = std::sync::mpsc::channel();
    // Exercise the production S3 type, stopping before any HTTP transport.
    let objects = S3Objects::new(
        "https://bucket.storage.invalid",
        "tenant",
        Duration::from_secs(1),
        move |method, key| {
            assert!(probe.try_lock().is_some(), "S3 lookup under pool lock");
            called.send((method, key.to_owned())).unwrap();
            Err(io::ErrorKind::PermissionDenied.into())
        },
    )
    .unwrap();
    let tier = ColdTier::start_with_cache_stats(objects, BUDGET.limits.max_part_bytes, 0).unwrap();
    let run = |policy: &BTreeMap<_, _>, receipts: &BTreeMap<_, _>| {
        ExemplarLinks::read_tiered_batch_combined_with_objects(
            &[(&bound, auth(&store.series))],
            policy,
            &pool,
            request,
            ColdWindowSource {
                local_root: store.projection.path(),
                tier: &tier,
                receipts,
            },
            BUDGET,
        )
    };
    assert_eq!(
        run(&BTreeMap::new(), &store.receipts),
        Err(LinkError::Forbidden)
    );
    let samples = BTreeMap::from([(store.series.series_id, sample(request, METRIC))]);
    // Same part ID from another archive cannot authorize a GET.
    let other = Store::new(OTHER);
    assert_eq!(run(&samples, &other.receipts), Err(LinkError::Unavailable));
    assert_eq!(tier.cache_stats().unwrap().object_gets, 0);
    assert_eq!(run(&samples, &store.receipts), Err(LinkError::Unavailable));
    let part = store.receipts.values().next().unwrap();
    assert_eq!(
        observed.try_recv().unwrap(),
        (S3Method::Get, format!("tenant/{}", part.object_name()))
    );
    assert_eq!(tier.cache_stats().unwrap().get_failures, 1);
}
